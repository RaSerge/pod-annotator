# pod-annotator controller

Simple k8s controller to take external-ip from service type:LoadBalancer and annotate corresponding pods.
Will be used with kubevirt in cozystack paas

## TL;DR

```shell
export REGISTRY=your_registry_url
make image
kubectl apply -f ./example-deploy
```
