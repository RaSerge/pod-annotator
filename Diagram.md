```mermaid
flowchart TD
    A[Controller Startup] --> B[Load Configuration]
    B --> C[Create Kubernetes Clientset]
    C --> D[Watch ConfigMap]
    D -->|UPDATE Event| E[Reload Config]
    E --> F[Recompile Filters]
    F --> G[Sync Namespaces]

    G --> H[Build Allowed Namespaces]
    H --> I[Start Informers]

    subgraph Informer Management
        I --> J[Create SharedInformerFactory]
        J --> K[Field Selector: metadata.namespace IN allowedNS]
        K --> L[Add Service Handlers]
        L --> M["AddFunc: handleService"]
        L --> N["UpdateFunc: handleService"]
        L --> O["DeleteFunc: handleServiceDeletion"]
        M --> P[Start Informers]
        N --> P
        O --> P
    end

    subgraph Service Event Handling
        P --> Q[Service Event]
        Q --> R[Get External IPs]
        R --> S["1. spec.externalIPs<br>2. status.loadBalancer.ingress"]
        S --> T[Find Matching Pods]
        T --> U[For Each Pod]
        U --> V[DeepCopy Pod]
        V --> W[Update Annotations]
        W --> X["Set annotation: strings.Join(IPs, ','"]
        X --> Y[Apply Update]
        Y --> Z["clientset.CoreV1().Pods().Update()"]
        Z --> AA{Conflict?}
        AA -->|Yes| AB[Log & Retry Later]
        AA -->|No| AC[Log Success]
    end

    subgraph Namespace Watch
        D --> AD[Watch Namespaces]
        AD --> AE[Namespace Event]
        AE --> AF[Apply Filters]
        AF --> AG["1. excludeNames regex<br>2. namePatterns regex<br>3. labelSelector"]
        AG --> AH[Update allowedNS Map]
        AH --> AI[Restart Informers]
        AI --> AJ["Close(informerStopCh)<br>Start New Informers"]
    end

    subgraph Maintenance
        A --> AK[Signal Handler]
        AK --> AL["SIGINT/SIGTERM → close(stopCh)"]
        A --> AM[Periodic Status]
        AM --> AN["Every 5 min:<br>Log allowedNS"]
    end
```
