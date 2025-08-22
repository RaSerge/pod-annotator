package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

const (
	defaultAnnotationKey      = "service-external-ip"
	defaultConfigMapName      = "pod-annotator-config"
	defaultConfigMapNamespace = "kube-system"
	defaultResyncPeriod       = 10 * time.Minute
	defaultStatusInterval     = 5 * time.Minute
	defaultLogLevel           = 2
)

type Config struct {
	NamePatterns       []string
	ExcludeNames       []string
	LabelSelector      string
	AnnotationKey      string
	ConfigMapName      string
	ConfigMapNamespace string
	ResyncPeriod       time.Duration
	LogLevel           int
}

type compiledNamespaceFilter struct {
	namePatterns  []*regexp.Regexp
	excludeNames  []*regexp.Regexp
	labelSelector labels.Selector
}

type Controller struct {
	clientset        *kubernetes.Clientset
	config          Config
	compiledFilter  compiledNamespaceFilter
	allowedNS       map[string]bool
	nsMutex         sync.RWMutex
	configMutex     sync.RWMutex
	stopCh          chan struct{}
	informerFactory informers.SharedInformerFactory
	informerStopCh  chan struct{}
}

func main() {
	klog.InitFlags(nil)

	klog.Info("Starting external-IP annotator controller")
	klog.V(2).Info("Verbosity level initialized")

	var (
		namePatterns  = flag.String("name-patterns", "", "Comma-separated namespace name regex patterns")
		excludeNames  = flag.String("exclude-names", "", "Comma-separated namespace names to exclude")
		labelSelector = flag.String("label-selector", "", "Namespace label selector")
		annotationKey = flag.String("annotation-key", defaultAnnotationKey, "Annotation key")
		configMapName = flag.String("configmap-name", defaultConfigMapName, "ConfigMap name")
		configMapNS   = flag.String("configmap-namespace", defaultConfigMapNamespace, "ConfigMap namespace")
		resyncPeriod  = flag.Duration("resync-period", defaultResyncPeriod, "Informer resync period")
		logLevel      = flag.Int("log-level", defaultLogLevel, "Default log verbosity level")
	)

	flag.Parse()

	config := Config{
		NamePatterns:       splitCommaSeparated(*namePatterns),
		ExcludeNames:       splitCommaSeparated(*excludeNames),
		LabelSelector:      *labelSelector,
		AnnotationKey:      *annotationKey,
		ConfigMapName:      *configMapName,
		ConfigMapNamespace: *configMapNS,
		ResyncPeriod:       *resyncPeriod,
		LogLevel:           *logLevel,
	}

	flag.Set("v", strconv.Itoa(config.LogLevel))
	klog.V(2).Infof("Initial configuration: %+v", config)

	clientConfig, err := rest.InClusterConfig()
	if err != nil {
		klog.Fatalf("Error creating in-cluster config: %v", err)
	}

	clientset, err := kubernetes.NewForConfig(clientConfig)
	if err != nil {
		klog.Fatalf("Error creating Kubernetes client: %v", err)
	}

	controller, err := NewController(clientset, config)
	if err != nil {
		klog.Fatalf("Error creating controller: %v", err)
	}

	go controller.watchConfigMap()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		klog.Infof("Received signal %v, shutting down", sig)
		controller.stop()
	}()

	if err := controller.Run(); err != nil {
		klog.Fatalf("Error running controller: %v", err)
	}
}

func NewController(clientset *kubernetes.Clientset, initialConfig Config) (*Controller, error) {
	klog.V(3).Info("Initializing new controller instance")

	c := &Controller{
		clientset: clientset,
		config:    initialConfig,
		allowedNS: make(map[string]bool),
		stopCh:    make(chan struct{}),
	}

	if err := c.updateConfig(initialConfig); err != nil {
		return nil, err
	}

	if err := c.syncNamespaces(); err != nil {
		return nil, fmt.Errorf("initial namespace sync failed: %w", err)
	}

	klog.V(2).Info("Controller initialized successfully")
	c.debugAllowedNamespaces()
	return c, nil
}

func (c *Controller) stop() {
	klog.Info("Initiating controller shutdown")
	if c.informerStopCh != nil {
		close(c.informerStopCh)
	}
	close(c.stopCh)
}

func (c *Controller) updateConfig(newConfig Config) error {
	klog.V(3).Info("Updating controller configuration")

	compiled, err := compileNamespaceFilter(newConfig.NamePatterns, newConfig.ExcludeNames, newConfig.LabelSelector)
	if err != nil {
		return fmt.Errorf("failed to compile namespace filter: %w", err)
	}

	c.configMutex.Lock()
	defer c.configMutex.Unlock()

	c.config = newConfig
	c.compiledFilter = compiled

	klog.V(2).Infof("Configuration updated: %+v", newConfig)
	return nil
}

func compileNamespaceFilter(namePatterns, excludeNames []string, labelSelector string) (compiledNamespaceFilter, error) {
	klog.V(4).Info("Compiling namespace filters")

	var patterns []*regexp.Regexp
	for _, pattern := range namePatterns {
		re, err := regexp.Compile("^" + pattern + "$")
		if err != nil {
			return compiledNamespaceFilter{}, fmt.Errorf("invalid regex pattern %q: %w", pattern, err)
		}
		patterns = append(patterns, re)
	}

	var excludePatterns []*regexp.Regexp
	for _, pattern := range excludeNames {
		re, err := regexp.Compile("^" + pattern + "$")
		if err != nil {
			return compiledNamespaceFilter{}, fmt.Errorf("invalid exclude pattern %q: %w", pattern, err)
		}
		excludePatterns = append(excludePatterns, re)
	}

	var selector labels.Selector
	if labelSelector != "" {
		var err error
		selector, err = labels.Parse(labelSelector)
		if err != nil {
			return compiledNamespaceFilter{}, fmt.Errorf("invalid label selector %q: %w", labelSelector, err)
		}
	}

	klog.V(4).Infof("Compiled %d name patterns, %d exclude patterns and label selector",
		len(patterns), len(excludePatterns))
	return compiledNamespaceFilter{
		namePatterns:  patterns,
		excludeNames:  excludePatterns,
		labelSelector: selector,
	}, nil
}

func (c *Controller) loadConfigFromConfigMap(cm *corev1.ConfigMap) error {
	klog.V(3).Info("Loading configuration from ConfigMap")

	currentConfig := c.getConfig()

	newConfig := Config{
		ConfigMapName:      currentConfig.ConfigMapName,
		ConfigMapNamespace: currentConfig.ConfigMapNamespace,
		ResyncPeriod:       currentConfig.ResyncPeriod,
		NamePatterns:       splitCommaSeparated(cm.Data["nsIncludeNamePatterns"]),
		ExcludeNames:       splitCommaSeparated(cm.Data["nsExcludeNames"]),
		LabelSelector:      cm.Data["nsLabelSelector"],
		AnnotationKey:      cm.Data["annotationKey"],
		LogLevel:           currentConfig.LogLevel,
	}

	if logLevelStr, exists := cm.Data["logLevel"]; exists {
		if logLevel, err := strconv.Atoi(logLevelStr); err == nil {
			newConfig.LogLevel = logLevel
			klog.V(2).Infof("Setting log level to %d from ConfigMap", logLevel)
		} else {
			klog.Warningf("Invalid logLevel in ConfigMap: %v", err)
		}
	}

	if newConfig.NamePatterns == nil {
		newConfig.NamePatterns = currentConfig.NamePatterns
		klog.V(4).Info("Using existing name patterns")
	}
	if newConfig.ExcludeNames == nil {
		newConfig.ExcludeNames = currentConfig.ExcludeNames
		klog.V(4).Info("Using existing exclude names")
	}
	if newConfig.LabelSelector == "" {
		newConfig.LabelSelector = currentConfig.LabelSelector
		klog.V(4).Info("Using existing label selector")
	}
	if newConfig.AnnotationKey == "" {
		newConfig.AnnotationKey = currentConfig.AnnotationKey
		klog.V(4).Info("Using existing annotation key")
	}

	klog.V(3).Infof("New configuration to apply: %+v", newConfig)
	if err := c.updateConfig(newConfig); err != nil {
		return err
	}

	flag.Set("v", strconv.Itoa(newConfig.LogLevel))
	return nil
}

func (c *Controller) getConfig() Config {
	c.configMutex.RLock()
	defer c.configMutex.RUnlock()
	return c.config
}

func (c *Controller) syncNamespaces() error {
	klog.V(3).Info("Synchronizing namespaces")

	namespaces, err := c.clientset.CoreV1().Namespaces().List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		klog.Errorf("Failed to list namespaces: %v", err)
		return fmt.Errorf("failed to list namespaces: %w", err)
	}

	c.nsMutex.Lock()
	defer c.nsMutex.Unlock()

	c.allowedNS = make(map[string]bool)
	config := c.getConfig()

	klog.V(4).Infof("Processing %d namespaces", len(namespaces.Items))
	for _, ns := range namespaces.Items {
		if c.matchesNamespace(&ns, config) {
			c.allowedNS[ns.Name] = true
			klog.V(5).Infof("Namespace %s matches filters", ns.Name)
		} else {
			klog.V(5).Infof("Namespace %s does not match filters", ns.Name)
		}
	}

	klog.V(2).Infof("Watching %d namespaces after sync", len(c.allowedNS))
	return nil
}

func (c *Controller) matchesNamespace(ns *corev1.Namespace, config Config) bool {
	klog.V(5).Infof("Checking if namespace %s matches filters", ns.Name)

	// Check explicit exclusions first
	for _, re := range c.compiledFilter.excludeNames {
		if re.MatchString(ns.Name) {
			klog.V(5).Infof("Namespace %s matches exclude pattern %s", ns.Name, re.String())
			return false
		}
	}

	// Check name patterns if specified
	if len(c.compiledFilter.namePatterns) > 0 {
		matched := false
		for _, re := range c.compiledFilter.namePatterns {
			if re.MatchString(ns.Name) {
				matched = true
				klog.V(5).Infof("Namespace %s matched name pattern %s", ns.Name, re.String())
				break
			}
		}
		if !matched {
			klog.V(5).Infof("Namespace %s did not match any name patterns", ns.Name)
			return false
		}
	}

	// Check label selector if specified
	if c.compiledFilter.labelSelector != nil {
		if !c.compiledFilter.labelSelector.Matches(labels.Set(ns.Labels)) {
			klog.V(5).Infof("Namespace %s did not match label selector", ns.Name)
			return false
		}
		klog.V(5).Infof("Namespace %s matched label selector", ns.Name)
	}

	return true
}

func (c *Controller) restartInformers() {
	c.nsMutex.RLock()
	allowedNamespaces := make([]string, 0, len(c.allowedNS))
	for ns := range c.allowedNS {
		allowedNamespaces = append(allowedNamespaces, ns)
	}
	c.nsMutex.RUnlock()

	// Stop existing informers if running
	if c.informerStopCh != nil {
		klog.V(3).Info("Stopping existing informers")
		close(c.informerStopCh)
	}

	if len(allowedNamespaces) == 0 {
		klog.Warning("No namespaces to watch, informers not started")
		return
	}

	klog.V(2).Infof("Starting informers for %d namespaces: %v", len(allowedNamespaces), allowedNamespaces)

	// Create new stop channel
	c.informerStopCh = make(chan struct{})

	// Create informer factory with field selector
	fieldSelector := fields.OneTermEqualSelector("metadata.namespace", strings.Join(allowedNamespaces, ","))
	c.informerFactory = informers.NewSharedInformerFactoryWithOptions(
		c.clientset,
		c.config.ResyncPeriod,
		informers.WithTweakListOptions(func(options *metav1.ListOptions) {
			options.FieldSelector = fieldSelector.String()
		}),
	)

	// Set up informers
	serviceInformer := c.informerFactory.Core().V1().Services().Informer()
	serviceInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.handleService,
		UpdateFunc: func(oldObj, newObj interface{}) { c.handleService(newObj) },
		DeleteFunc: c.handleServiceDeletion,
	})

	// Start the informer factory
	c.informerFactory.Start(c.informerStopCh)

	// Wait for cache sync
	if !cache.WaitForCacheSync(c.informerStopCh, serviceInformer.HasSynced) {
		klog.Error("Timed out waiting for service informer cache to sync")
		return
	}
	klog.V(2).Info("Service informer cache synced successfully")
}

func (c *Controller) watchNamespaces() {
	klog.V(3).Info("Starting namespace watcher")

	watcher, err := c.clientset.CoreV1().Namespaces().Watch(context.TODO(), metav1.ListOptions{})
	if err != nil {
		klog.Errorf("Failed to watch namespaces: %v", err)
		return
	}

	for {
		select {
		case <-c.stopCh:
			klog.V(3).Info("Stopping namespace watcher")
			watcher.Stop()
			return
		case event, ok := <-watcher.ResultChan():
			if !ok {
				klog.Info("Namespace watcher channel closed, restarting...")
				time.Sleep(5 * time.Second)
				go c.watchNamespaces()
				return
			}

			ns, ok := event.Object.(*corev1.Namespace)
			if !ok {
				klog.V(4).Info("Received non-Namespace event")
				continue
			}

			c.nsMutex.Lock()
			namespaceChanged := false
			switch event.Type {
			case "ADDED", "MODIFIED":
				if c.matchesNamespace(ns, c.getConfig()) {
					if !c.allowedNS[ns.Name] {
						c.allowedNS[ns.Name] = true
						namespaceChanged = true
						klog.V(3).Infof("Added namespace %s to watch list", ns.Name)
					}
				} else if c.allowedNS[ns.Name] {
					delete(c.allowedNS, ns.Name)
					namespaceChanged = true
					klog.V(3).Infof("Removed namespace %s from watch list", ns.Name)
				}
			case "DELETED":
				if c.allowedNS[ns.Name] {
					delete(c.allowedNS, ns.Name)
					namespaceChanged = true
					klog.V(3).Infof("Deleted namespace %s from watch list", ns.Name)
				}
			}
			c.nsMutex.Unlock()

			if namespaceChanged {
				klog.V(2).Info("Namespace watch list changed, restarting informers")
				c.restartInformers()
				c.debugAllowedNamespaces()
			}
		}
	}
}

func (c *Controller) debugAllowedNamespaces() {
	c.nsMutex.RLock()
	defer c.nsMutex.RUnlock()

	klog.Infof("Currently watching %d namespaces:", len(c.allowedNS))
	for ns := range c.allowedNS {
		klog.Infof("- %s", ns)
	}
}

func (c *Controller) Run() error {
	klog.Info("Starting controller main loop")
	defer func() {
		klog.Info("Controller main loop stopped")
	}()

	// Start all watchers first
	go c.watchNamespaces()
	go c.logStatusPeriodically()

	// Initial informer setup
	c.restartInformers()

	<-c.stopCh
	return nil
}

func (c *Controller) logStatusPeriodically() {
	klog.V(3).Info("Starting periodic status logger")
	ticker := time.NewTicker(defaultStatusInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			klog.V(3).Info("Stopping periodic status logger")
			return
		case <-ticker.C:
			c.debugAllowedNamespaces()
		}
	}
}

func (c *Controller) watchConfigMap() {
	config := c.getConfig()
	klog.V(3).Infof("Starting ConfigMap watcher for %s/%s", config.ConfigMapNamespace, config.ConfigMapName)

	watcher, err := c.clientset.CoreV1().ConfigMaps(config.ConfigMapNamespace).Watch(context.TODO(), metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("metadata.name", config.ConfigMapName).String(),
	})
	if err != nil {
		klog.Errorf("Failed to watch ConfigMap %s/%s: %v", config.ConfigMapNamespace, config.ConfigMapName, err)
		return
	}

	for {
		select {
		case <-c.stopCh:
			klog.V(3).Info("Stopping ConfigMap watcher")
			watcher.Stop()
			return
		case event, ok := <-watcher.ResultChan():
			if !ok {
				klog.Info("ConfigMap watcher channel closed, restarting...")
				time.Sleep(5 * time.Second)
				go c.watchConfigMap()
				return
			}

			cm, ok := event.Object.(*corev1.ConfigMap)
			if !ok {
				klog.V(4).Info("Received non-ConfigMap event")
				continue
			}

			klog.V(2).Info("ConfigMap updated, reloading configuration")
			if err := c.loadConfigFromConfigMap(cm); err != nil {
				klog.Errorf("Failed to load config from ConfigMap: %v", err)
			}
		}
	}
}

func (c *Controller) handleService(obj interface{}) {
	svc, ok := obj.(*corev1.Service)
	if !ok {
		klog.Errorf("Expected Service object but got %T", obj)
		return
	}

	klog.V(3).Infof("Processing service: %s/%s", svc.Namespace, svc.Name)

	externalIPs := getExternalIPs(svc)
	if len(externalIPs) == 0 {
		klog.V(4).Infof("Service %s/%s has no external IPs", svc.Namespace, svc.Name)
		return
	}

	klog.V(2).Infof("Service %s/%s has external IPs: %v", svc.Namespace, svc.Name, externalIPs)

	selector := labels.Set(svc.Spec.Selector).AsSelector()
	pods, err := c.clientset.CoreV1().Pods(svc.Namespace).List(context.TODO(), metav1.ListOptions{
		LabelSelector: selector.String(),
	})
	if err != nil {
		klog.Errorf("Error getting pods for service %s/%s: %v", svc.Namespace, svc.Name, err)
		return
	}

	klog.V(3).Infof("Found %d pods for service %s/%s", len(pods.Items), svc.Namespace, svc.Name)
	for _, pod := range pods.Items {
		c.reconcilePod(&pod, externalIPs, c.config.AnnotationKey)
	}
}

func getExternalIPs(svc *corev1.Service) []string {
	externalIPs := svc.Spec.ExternalIPs
	if svc.Spec.Type == corev1.ServiceTypeLoadBalancer {
		for _, ing := range svc.Status.LoadBalancer.Ingress {
			if ing.IP != "" {
				externalIPs = append(externalIPs, ing.IP)
			}
		}
	}
	return externalIPs
}

// FIXED: Using DeepCopy and conflict handling
func (c *Controller) reconcilePod(pod *corev1.Pod, externalIPs []string, annotationKey string) {
	klog.V(4).Infof("Reconciling pod %s/%s", pod.Namespace, pod.Name)

	// Create a mutable copy of the pod
	podCopy := pod.DeepCopy()

	// Initialize annotations map if needed
	if podCopy.Annotations == nil {
		podCopy.Annotations = make(map[string]string)
	}

	// Create comma-separated string of IPs
	currentAnnotation := podCopy.Annotations[annotationKey]
	newAnnotation := strings.Join(externalIPs, ",")

	if currentAnnotation == newAnnotation {
		klog.V(5).Infof("Pod %s/%s already has correct annotation", pod.Namespace, pod.Name)
		return
	}

	// Update annotation
	podCopy.Annotations[annotationKey] = newAnnotation

	klog.V(2).Infof("Updating pod %s/%s annotation from '%s' to '%s'",
		pod.Namespace, pod.Name, currentAnnotation, newAnnotation)

	_, err := c.clientset.CoreV1().Pods(podCopy.Namespace).Update(context.TODO(), podCopy, metav1.UpdateOptions{})
	if err != nil {
		if errors.IsConflict(err) {
			klog.V(3).Infof("Conflict updating pod %s/%s, will retry on next sync", pod.Namespace, pod.Name)
		} else {
			klog.Errorf("Error updating pod %s/%s: %v", pod.Namespace, pod.Name, err)
		}
	} else {
		klog.V(2).Infof("Successfully updated pod %s/%s", pod.Namespace, pod.Name)
	}
}

func (c *Controller) handleServiceDeletion(obj interface{}) {
	svc, ok := obj.(*corev1.Service)
	if !ok {
		klog.Errorf("Expected Service object but got %T", obj)
		return
	}

	config := c.getConfig()
	klog.V(3).Infof("Processing deletion of service: %s/%s", svc.Namespace, svc.Name)

	selector := labels.Set(svc.Spec.Selector).AsSelector()
	pods, err := c.clientset.CoreV1().Pods(svc.Namespace).List(context.TODO(), metav1.ListOptions{
		LabelSelector: selector.String(),
	})
	if err != nil {
		klog.Errorf("Error getting pods for deleted service %s/%s: %v", svc.Namespace, svc.Name, err)
		return
	}

	klog.V(3).Infof("Found %d pods for deleted service %s/%s", len(pods.Items), svc.Namespace, svc.Name)
	for _, pod := range pods.Items {
		if _, exists := pod.Annotations[config.AnnotationKey]; exists {
			// Create mutable copy
			podCopy := pod.DeepCopy()
			klog.V(3).Infof("Removing annotation from pod %s/%s", pod.Namespace, pod.Name)
			delete(podCopy.Annotations, config.AnnotationKey)

			_, err := c.clientset.CoreV1().Pods(podCopy.Namespace).Update(context.TODO(), podCopy, metav1.UpdateOptions{})
			if err != nil {
				if errors.IsConflict(err) {
					klog.V(3).Infof("Conflict removing annotation from pod %s/%s", pod.Namespace, pod.Name)
				} else {
					klog.Errorf("Error removing annotation from pod %s/%s: %v", pod.Namespace, pod.Name, err)
				}
			} else {
				klog.V(2).Infof("Successfully removed annotation from pod %s/%s", pod.Namespace, pod.Name)
			}
		}
	}
}

func splitCommaSeparated(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}