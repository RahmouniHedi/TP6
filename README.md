# TP6 — Communication inter-services avec gRPC & Protocol Buffers

Ce README regroupe l'architecture TP6, les réponses complètes aux questions du TP, l'historique Git du dépôt de configuration, les tableaux de tests et les captures d'écran disponibles dans `screenshots/`. Le projet multi-modules Spring Boot / Spring Cloud se trouve dans `calculatrice-spring-cloud/` et le dépôt Git externe de configuration dans son voisin `calculatrice-config-repo/` (également archivé avec `.git/` dans `calculatrice-spring-cloud/calculatrice-config-repo.zip`).

---

## 1. Architecture TP6 : gRPC & Protocol Buffers

### Vue d'ensemble des services et ports

Dans le TP6, l'architecture conserve l'annuaire Eureka, le serveur de configuration Spring Cloud Config, la passerelle REST Spring Cloud Gateway et deux instances de `calcul-service`, tout en remplaçant les appels REST OpenFeign entre `historique-service` et `calcul-service` par des appels **gRPC sur HTTP/2** avec sérialisation binaire **Protocol Buffers (proto3)**.

| Service / Module | Rôle TP6 | Port HTTP / REST | Port gRPC (Netty) | Dépendances clés ajoutées / utilisées |
|---|---|---|---|---|
| `eureka-service` | Annuaire de services + métadonnées | `8761` | — | `spring-cloud-starter-netflix-eureka-server` |
| `config-service` | Serveur de configuration Git (`calculatrice-config-repo`) | `9999` | — | `spring-cloud-config-server`, `eureka-client` |
| `calcul-service` (instance 1) | API REST conservée + **Serveur gRPC** (`CalculGrpcService`) | `8081` | `9091` | `spring-grpc-server-spring-boot-starter`, `grpc-services`, `protobuf-maven-plugin` |
| `calcul-service` (instance 2) | Réplica REST + **Serveur gRPC** | `8083` | `9093` | Idem (lancé avec `--server.port=8083 --spring.grpc.server.port=9093`) |
| `historique-service` | API REST `/operations` + **Client gRPC** (`CalculGrpcClient`) | `8082` | — | `spring-grpc-client-spring-boot-starter`, `protobuf-maven-plugin` (`openfeign` conservé) |
| `gateway-service` | Point d'entrée REST unique (`lb://`) + Swagger UI agrégé | `8888` | — | `spring-cloud-starter-gateway-server-webflux`, `eureka-client` |

### Versions et gestion des dépendances (`pom.xml`)

- **Spring Boot :** `4.0.9` | **Spring Cloud :** `2025.1.2` | **Java :** `17`
- **Spring gRPC BOM :** `org.springframework.grpc:spring-grpc-dependencies:1.0.3` (importé dans `<dependencyManagement>` pour éviter toute balise `<version>` sur `spring-grpc-*` et `grpc-services`)
- **Protobuf :** `4.33.4` (`protocVersion`) | **gRPC Java :** `1.77.1` (`protoc-gen-grpc-java`)
- **Plugin Maven :** `io.github.ascopes:protobuf-maven-plugin:4.0.3`

### Flux d'appel inter-services

1. **Client externe $\rightarrow$ `gateway-service` (`8888`)** : requêtes REST/JSON classiques (`POST /historique-service/operations`, `GET /calcul-service/calcul/config`, etc.).
2. **`historique-service` (`8082`) $\rightarrow$ `eureka-service` (`8761`)** : `CalculGrpcClient` interroge `DiscoveryClient.getInstances("calcul-service")` et lit la métadonnée `grpc.port` (`9091` ou `9093`) publiée par `calculatrice-config-repo/calcul-service.properties`.
3. **`historique-service` $\rightarrow$ `calcul-service` (`9091` / `9093`)** : sélection Round-Robin via `AtomicInteger` + `Math.floorMod`, réutilisation du `ManagedChannel` HTTP/2 mis en cache dans `ConcurrentHashMap`, et appel du stub bloquant `CalculGrpc.newBlockingStub(canal).calculer(requete)`.
4. **`calcul-service` (`CalculGrpcService`)** : vérifie dynamiquement `calcul.max-operande` via `Environment`, exécute le calcul via `Calculatrice`, puis retourne `CalculReponse` (ou lève une exception interceptée par `CalculGrpcConfig` en `Status.INVALID_ARGUMENT`).

![Six configurations de lancement dans IntelliJ IDEA](screenshots/tp6_04_intellij_6_services.png)

*Volet Services d'IntelliJ IDEA montrant les 6 instances actives du TP6 : `EurekaServiceApplication`, `ConfigServiceApplication`, `CalculServiceApplication`, `CalculServiceApplication(1)`, `HistoriqueServiceApplication` et `GatewayServiceApplication`.*

---

## 2. Réponses aux questions du TP6

### Partie A — Conception et principes (A.4)

#### Question A.4.1 — Pourquoi adopter gRPC en interne tout en conservant REST à l'extérieur ?
- **En interne (`historique-service` $\rightarrow$ `calcul-service`) :** gRPC s'appuie sur **HTTP/2** (connexions persistantes, multiplexage de requêtes, entêtes compressés) et sur **Protocol Buffers** (sérialisation binaire compacte, plus rapide et moins verbeuse que JSON). Le contrat `.proto` fournit un typage fort et génère automatiquement les stubs client et squelettes serveur.
- **À l'extérieur (`gateway-service:8888`) :** les navigateurs, Swagger UI et clients HTTP standards consomment nativement REST/JSON sur HTTP/1.1. Conserver la façade REST préserve la compatibilité avec les clients existants et la passerelle API.

#### Question A.4.2 — Rôle du contrat `calcul.proto` et des options de génération Java
Le fichier `calcul.proto` définit l'interface stricte partagée entre producteur (`calcul-service`) et consommateur (`historique-service`). Les deux modules doivent posséder exactement la même définition :
- `syntax = "proto3";` : version 3 du langage Protobuf.
- `package calcul;` : espace de noms gRPC du service (`calcul.Calcul`).
- `option java_package = "com.exemple.calcul.grpc";` : package Java des classes générées dans `target/generated-sources/protobuf/`.
- `option java_multiple_files = true;` : génère un fichier `.java` séparé par message (`CalculRequest.java`, `CalculReponse.java`, etc.) plutôt qu'une classe monolithique.
- `option java_outer_classname = "CalculProto";` : nom de la classe englobante contenant les descripteurs Protobuf.

#### Question A.4.3 — Comment `historique-service` découvre-t-il le port gRPC des instances de `calcul-service` ?
Eureka enregistre par défaut le port du serveur Web Tomcat (`server.port` = `8081` ou `8083`), et non le port du serveur gRPC Netty (`spring.grpc.server.port` = `9091` ou `9093`). Pour combler ce manque :
1. `calculatrice-config-repo/calcul-service.properties` publie `eureka.instance.metadata-map.grpc.port=${spring.grpc.server.port}`.
2. Chaque instance de `calcul-service` résout localement `${spring.grpc.server.port}` (`9091` ou `9093`) et l'envoie dans ses métadonnées Eureka.
3. `CalculGrpcClient` récupère les `ServiceInstance` via `DiscoveryClient.getInstances("calcul-service")` et lit `instance.getMetadata().getOrDefault("grpc.port", "9090")` pour construire `host:portGrpc`.

#### Question A.4.4 — Différence entre RPC unitaire (`Calculer`) et Server Streaming (`Table`), et gestion du Round-Robin
- **RPC unitaire (`rpc Calculer (CalculRequest) returns (CalculReponse)`) :** modèle requête/réponse 1-à-1 classique ; le serveur appelle une fois `onNext(reponse)` puis `onCompleted()`.
- **Server Streaming (`rpc Table (CalculRequest) returns (stream CalculReponse)`) :** le client envoie une seule requête et le serveur émet un flux continu de réponses (`onNext(...)` à chaque itération) sur le même stream HTTP/2 avant d'appeler `onCompleted()`.
- **Répartition de charge :** contrairement à OpenFeign qui délègue à Spring Cloud LoadBalancer HTTP, `CalculGrpcClient` implémente explicitement un Round-Robin sur la liste renvoyée par Eureka grâce à `Math.floorMod(compteur.getAndIncrement(), instances.size())` et met en cache les canaux `ManagedChannel` par adresse dans une `ConcurrentHashMap`.

---

### Partie B — Contrat Protobuf & Génération Maven (B.1 – B.2)

#### Question B.1 — Rôle de `protobuf-maven-plugin` et des 6 fichiers générés dans `target/generated-sources/protobuf`
Lors de `mvn compile`, `io.github.ascopes:protobuf-maven-plugin` (`4.0.3`) exécute `protoc` (`4.33.4`) et le générateur `protoc-gen-grpc-java` (`1.77.1`) sur `src/main/proto/calcul.proto`. Six fichiers Java sont générés dans `com/exemple/calcul/grpc/` :
- `CalculRequest.java` et `CalculRequestOrBuilder.java` : classe message immuable + *Builder* pour la requête (`operateur`, `a`, `b`).
- `CalculReponse.java` et `CalculReponseOrBuilder.java` : classe message immuable + *Builder* pour la réponse (`operateur`, `a`, `b`, `resultat`, `port`).
- `CalculProto.java` : descripteur du schéma Protobuf compilé.
- `CalculGrpc.java` : classe contenant `CalculGrpc.CalculImplBase` (squelette serveur à étendre) et les stubs clients (`newBlockingStub`, `newStub`, `newFutureStub`).

Ces fichiers étant régénérés automatiquement à chaque compilation, il ne faut **ni les modifier manuellement, ni versionner `target/` dans Git**.

![Génération Protobuf et CalculGrpc.java dans IntelliJ](screenshots/tp6_01_protobuf_calculgrpc.jpg)

*Fenêtre IntelliJ montrant les 6 fichiers générés sous `target/generated-sources/protobuf/com.exemple.calcul.grpc`, la classe `CalculGrpc.CalculImplBase` ouverte dans l'éditeur avec l'avertissement « Generated source files should not be edited », et `BUILD SUCCESS` dans le terminal Maven.*

#### Question B.2 — Choix des types Protobuf, numéros de champs et rôle du BOM `spring-grpc-dependencies`
- **Types et tags :** `string operateur = 1;`, `int32 a = 2;`, `int32 b = 3;`, `double resultat = 4;`, `int32 port = 5;`. Sur le réseau, Protobuf encode les numéros de champs (`1..5`) plutôt que les noms en texte, réduisant la taille des trames et assurant la compatibilité tant que les numéros existants ne sont pas réattribués.
- **BOM `spring-grpc-dependencies:1.0.3` :** importé dans `<dependencyManagement>` des `pom.xml` de `calcul-service` et `historique-service`, il garantit la cohérence des versions transitives entre Spring gRPC, `io.grpc:*` et `com.google.protobuf:*` sans ajouter de balise `<version>` dans `<dependencies>`.

---

### Partie C — Serveur gRPC dans `calcul-service` (C.1 – C.3)

#### Question C.1 — Fonctionnement de `CalculGrpcService` (`@GrpcService`, `CalculImplBase`, `StreamObserver`)
- `@GrpcService` déclare `CalculGrpcService` comme service gRPC enregistré automatiquement auprès du serveur Netty embarqué (ports `9091` / `9093`), en parallèle du serveur Tomcat (`8081` / `8083`) qui continue de servir `CalculController`.
- La classe hérite de `CalculGrpc.CalculImplBase` (qui implémente `io.grpc.BindableService`).
- La méthode `calculer(CalculRequest request, StreamObserver<CalculReponse> responseObserver)` ne retourne rien (`void`) : elle pousse la réponse construite avec `CalculReponse.newBuilder()...build()` via `responseObserver.onNext(reponse)`, puis clôt l'appel via `responseObserver.onCompleted()`.

#### Question C.2 — Rôle de `CalculGrpcConfig` (`GrpcExceptionHandler`) et traduction des exceptions
Sans gestionnaire d'exceptions gRPC, une `ArithmeticException` (division par 0) ou une `IllegalArgumentException` (opérande hors limite ou opérateur inconnu) remonterait au client avec le statut générique `UNKNOWN`.
Dans `CalculGrpcConfig`, le bean `GrpcExceptionHandler` intercepte `ArithmeticException` et `IllegalArgumentException` et les convertit en :
```java
Status.INVALID_ARGUMENT
        .withDescription("Erreur : " + exception.getMessage())
        .asException()
```
Ainsi, une division par zéro produit exactement le code gRPC `3 INVALID_ARGUMENT` et la description `"Erreur : Division par 0 impossible"`, exploitable aussi bien dans Postman que dans `OperationController`.

![Erreur gRPC INVALID_ARGUMENT dans Postman](screenshots/tp6_03_postman_grpc_invalid_argument.png)

*Test gRPC Postman sur `localhost:9091` (`Calcul / Calculer`) avec `{"operateur": "division", "a": 7, "b": 0}` : le serveur retourne le statut `3 INVALID_ARGUMENT` et le message `Erreur : Division par 0 impossible`.*

#### Question C.3 — Utilité de `grpc-services` et publication dynamique de `grpc.port` dans Eureka
- La dépendance `io.grpc:grpc-services` active **gRPC Server Reflection** (`grpc.reflection.v1.ServerReflection`) et le service de santé (`grpc.health.v1.Health`). Cela permet à Postman ou `grpcurl` d'interroger `localhost:9091` ou `localhost:9093` pour découvrir automatiquement les méthodes `calcul.Calcul/Calculer` et `calcul.Calcul/Table` sans importer manuellement `calcul.proto`.
- Chaque instance définit son port gRPC localement (`spring.grpc.server.port=9091` dans `application.properties`, et `--spring.grpc.server.port=9093` au lancement de la 2e instance), tandis que `eureka.instance.metadata-map.grpc.port=${spring.grpc.server.port}` dans `calculatrice-config-repo/calcul-service.properties` publie la bonne valeur dans Eureka.

![Métadonnées gRPC et tableau de bord Eureka](screenshots/tp6_02_eureka_grpc_metadata.jpg)

*En haut (`http://localhost:8761/eureka/apps/CALCUL-SERVICE`) : extrait XML de l'instance `8081` exposant `<grpc.port>9091</grpc.port>` dans `<metadata>`. En bas (`http://localhost:8761`) : tableau de bord Eureka affichant `CALCUL-SERVICE` (`UP (2) - calcul-service:8083 , calcul-service:8081`), `CONFIG-SERVICE` (`9999`), `GATEWAY-SERVICE` (`8888`) et `HISTORIQUE-SERVICE` (`8082`).*

---

### Partie D — Client gRPC dans `historique-service`, Load Balancing & Failover (D.1 – D.4)

#### Question D.1 — Pourquoi `CalculGrpcClient` combine `DiscoveryClient`, `GrpcChannelFactory`, `ConcurrentHashMap` et `AtomicInteger` ?
- `DiscoveryClient.getInstances("calcul-service")` fournit à chaque appel la liste actualisée des instances actives connues d'Eureka. Si la liste est vide, une `IllegalStateException("Aucune instance de calcul-service dans l'annuaire")` est levée.
- `AtomicInteger compteur` avec `Math.floorMod(compteur.getAndIncrement(), instances.size())` garantit un **Round-Robin thread-safe** sans jamais produire d'indice négatif même en cas de débordement d'entier.
- `ConcurrentHashMap<String, ManagedChannel> canaux` met en cache un canal HTTP/2 par adresse `host:portGrpc` via `canaux.computeIfAbsent(adresse, channelFactory::createChannel)` afin d'éviter la recréation coûteuse d'une connexion TCP/HTTP/2 à chaque requête.

#### Question D.2 — Traduction des erreurs gRPC en réponses HTTP REST dans `OperationController`
Dans `OperationController.calculer(Operation op)` :
1. **Validation préalable :** si `op == null`, `op.getOperateur() == null` ou l'opérateur n'appartient pas à `["somme", "soustraction", "produit", "division"]`, retour immédiat `400 Bad Request` (`{"erreur": "Operateur inconnu : ..."}`) sans appel réseau gRPC.
2. **`StatusRuntimeException` avec `Status.Code.INVALID_ARGUMENT` :** erreur métier propagée par `CalculGrpcConfig` (division par 0, opérande > limite) $\rightarrow$ **`400 Bad Request`** avec la description gRPC (`"Erreur : ..."`).
3. **Autre `StatusRuntimeException` (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, etc.) :** panne réseau ou serveur gRPC injoignable $\rightarrow$ **`503 Service Unavailable`** (`{"erreur": "calcul-service injoignable (gRPC <CODE>)"}`).
4. **`IllegalStateException` :** aucune instance de `calcul-service` présente dans Eureka $\rightarrow$ **`503 Service Unavailable`** avec le message d'erreur.

#### Question D.3 — Comportement lors de l'arrêt d'une instance de `calcul-service` (Failover D.5)
Lorsqu'une des deux instances (`8081/9091` ou `8083/9093`) est arrêtée brutalement :
- Pendant quelques secondes (jusqu'à expiration du bail de `10s`, cycle d'éviction Eureka de `5s` avec `enable-self-preservation=false`, et rafraîchissement du registre client toutes les `5s`), `DiscoveryClient` peut encore retourner l'instance arrêtée, provoquant ponctuellement un `503` (`gRPC UNAVAILABLE`) sur la requête dirigée vers elle.
- Dès que l'instance arrêtée est retirée de l'annuaire Eureka et que le cache client est rafraîchi, `DiscoveryClient` ne renvoie plus que l'instance survivante et toutes les requêtes suivantes aboutissent en `201 Created` sans interruption.

![Boucle de 10 requêtes POST /operations après arrêt d'une instance (D.5)](screenshots/tp6_05_failover_d5.png)

*Terminal PowerShell exécutant la boucle de 10 requêtes `POST /operations` après retrait de l'instance arrêtée : les 10 appels consécutifs (`1` à `10`) retournent tous `201` avec `{"id":2..11,"operateur":"somme","a":1,"b":2,"resultat":3.0}`.*

#### Question D.4 — Pourquoi conserver `CalculClient.java` (OpenFeign) et `CalculController.java` (REST) ?
- `CalculController` reste indispensable car `gateway-service` expose toujours les routes REST `/calcul/**` et `/calcul-service/**` (plus `/calcul/config` pour inspecter la configuration active).
- `CalculClient.java` (`@FeignClient(name = "CALCUL-SERVICE")`) et la dépendance `spring-cloud-starter-openfeign` ont été volontairement conservés dans `historique-service` (bien qu'inutilisés par `OperationController`) afin de servir de référence directe de comparaison entre l'approche REST déclarative (TP4/TP5) et le client gRPC (TP6).

---

### Partie E — Rafraîchissement dynamique & Server Streaming (E.1 – E.4)

#### Question E.1 — Pourquoi ne pas annoter `CalculGrpcService` avec `@RefreshScope`, et comment lit-il `calcul.max-operande` à chaud ?
`Spring gRPC` enregistre les services au démarrage via les beans implémentant `io.grpc.BindableService` (`CalculGrpc.CalculImplBase`). Si l'on ajoute `@RefreshScope`, Spring remplace le bean réel par un proxy CGLIB dynamique qui peut perturber l'enregistrement ou la liaison gRPC (`bindService()`).
Pour supporter `POST /actuator/refresh` sans redémarrer, `CalculGrpcService` injecte `org.springframework.core.env.Environment` et lit la propriété à la volée à chaque appel dans `verifierLimite(int a, int b)` :
```java
int max = env.getProperty("calcul.max-operande", Integer.class, Integer.MAX_VALUE);
```
Dès qu'`Environment` est actualisé par `/actuator/refresh`, les appels gRPC suivants appliquent immédiatement la nouvelle borne.

#### Question E.2 — Effet d'un refresh partiel vs complet lors du changement de `calcul.max-operande=500`
Lors de l'étape E.2 (`calcul.max-operande=500` commité dans `calculatrice-config-repo`), si l'on appelle `POST /actuator/refresh` uniquement sur l'instance `8081` (`9091`) et pas sur `8083` (`9093`), `8081` rejette `a=600` (`400 Bad Request`) tandis que `8083` continue de l'accepter (`201 Created` via `max=2000`). En Round-Robin, le comportement devient incohérent d'une requête à l'autre. Il faut donc rafraîchir **chaque instance** (`POST http://localhost:8081/actuator/refresh` et `POST http://localhost:8083/actuator/refresh`) pour que les deux serveurs gRPC et leurs contrôleurs REST convergent vers `max=500`.

#### Question E.3 — Fonctionnement du Server Streaming `rpc Table`
La déclaration `rpc Table (CalculRequest) returns (stream CalculReponse);` dans `calcul.proto` indique que le serveur peut émettre plusieurs messages `CalculReponse` pour une seule `CalculRequest`. Dans `CalculGrpcService.table(...)` :
- Pour `i` allant de `1` à `request.getB()`, le serveur construit une `CalculReponse` (`operateur="produit"`, `a`, `b=i`, `resultat=calculService.produit(a, i)`, `port`), appelle `responseObserver.onNext(...)`, puis attend `500 ms` (`Thread.sleep(500)`).
- En fin de boucle, il appelle `responseObserver.onCompleted()`.
- Vérification en direct (pour `a=7, b=10` sur `:9091`) : le client reçoit les 10 multiples (`7, 14, ..., 70`) au fil de l'eau sur un unique appel HTTP/2 en environ `5023 ms` (et pour `a=7, b=4` sur `:9093`, 4 messages en `2010 ms`).

#### Question E.4 — Choix du stub client (`newBlockingStub` vs `newStub` asynchrone) pour consommer un flux gRPC
- `CalculGrpc.newBlockingStub(canal)` convient parfaitement au RPC unitaire `calculer(...)` dans `CalculGrpcClient` (appel synchrone simple dans un contrôleur Spring MVC). Pour un *Server Streaming* (`table`), `newBlockingStub` expose un `Iterator<CalculReponse>` qui bloque entre chaque élément.
- Si `historique-service` devait relayer un flux gRPC vers un client sans bloquer le thread appelant (par exemple via `SseEmitter` ou WebFlux), il faudrait utiliser le stub asynchrone `CalculGrpc.newStub(canal)` en lui passant un `StreamObserver<CalculReponse>` recevant `onNext`, `onError` et `onCompleted`.

---

## 3. Questions de synthèse (1 à 12)

### 1. Tableau comparatif TP5 (REST/OpenFeign) vs TP6 (gRPC/Protobuf) et étapes d'observation (A.3 $\rightarrow$ étapes)

| Aspect | TP5 (REST / OpenFeign) | TP6 (gRPC / Protocol Buffers) | Étape(s) d'observation |
|---|---|---|---|
| **Protocole de transport** | HTTP/1.1 texte | HTTP/2 binaire (multiplexage, connexions persistantes) | A.3, C.4, D.4 |
| **Format d'échange** | JSON / texte brut | Protocol Buffers (`proto3`) binaire compact | A.3, B.1, C.5 |
| **Contrat d'interface** | Annotations Spring MVC + interface `@FeignClient` | Fichier `.proto` partagé (`calcul.proto`) | A.3, B.1, D.1 |
| **Génération de code** | Aucune (réflexion/proxy dynamique Feign au runtime) | `protoc` + `protoc-gen-grpc-java` (`protobuf-maven-plugin`) | A.3, B.1–B.2 |
| **Découverte du port** | Port HTTP unique enregistré par Eureka (`8081`/`8083`) | Port REST dans Eureka + `metadata-map.grpc.port` (`9091`/`9093`) | A.3, C.3, D.1 |
| **Serveur embarqué métier** | Tomcat uniquement (`calcul-service`) | Tomcat (`8081`/`8083`) + Netty gRPC (`9091`/`9093`) | A.3, C.1, C.3 |
| **Client inter-services** | `@FeignClient` (`CalculClient`) | `CalculGrpcClient` + `GrpcChannelFactory` + `newBlockingStub` | A.3, D.1, D.2 |
| **Équilibrage de charge** | Automatique via Spring Cloud LoadBalancer | Round-Robin explicite (`AtomicInteger` + `Math.floorMod`) sur `DiscoveryClient` | A.3, D.1, D.4 |
| **Gestion des erreurs** | `FeignException` + codes HTTP `400` / `503` | `GrpcExceptionHandler` (`INVALID_ARGUMENT`) $\rightarrow$ `StatusRuntimeException` | A.3, C.2, D.2 |
| **Streaming** | Non utilisé (requête/réponse unitaire) | *Server Streaming* natif (`rpc Table` $\rightarrow$ `stream CalculReponse`) | A.3, E.3 |
| **Refresh de configuration** | `@RefreshScope` sur contrôleurs REST (`CalculController`, `ConfigController`) | Lecture dynamique via `Environment` dans `CalculGrpcService` | A.3, E.1, E.2 |
| **Outils de test & introspection** | Swagger UI, `curl`, `.http`, navigateur | Postman gRPC / `grpcurl` via Server Reflection + Swagger REST sur `8082`/`8888` | A.3, C.5, D.4, E.3 |

### 2. Schéma texte du trajet complet d'une requête `POST /historique-service/operations`

```text
Client REST
  |  POST http://localhost:8888/historique-service/operations
  |  Body: {"operateur":"somme","a":8,"b":2}
  v
gateway-service (Netty :8888)
  |-- Match route-historique-service (Path=/historique-service/**)
  |-- StripPrefix=1 -> /operations
  |-- Résout lb://HISTORIQUE-SERVICE via Eureka (:8761)
  |-- Ajoute X-Forwarded-Host / X-Forwarded-Port (8888)
  v
historique-service (Tomcat :8082) -> OperationController.creer()
  |-- Vérifie taille < HistoriqueParams.maxOperations (50)
  |-- Valide opérateur dans ["somme","soustraction","produit","division"]
  |-- Appelle CalculGrpcClient.calculer("somme", 8, 2)
  |     |-- discoveryClient.getInstances("calcul-service") -> [8081, 8083]
  |     |-- Round-Robin AtomicInteger -> sélectionne une instance
  |     |-- Lit metadata.getOrDefault("grpc.port", "9090") -> 9091 ou 9093
  |     |-- Récupère/crée ManagedChannel HTTP/2 dans ConcurrentHashMap
  |     '-- CalculGrpc.newBlockingStub(canal).calculer(CalculRequest)
  v
calcul-service (Netty gRPC :9091 ou :9093) -> CalculGrpcService.calculer()
  |-- verifierLimite(8, 2) via env.getProperty("calcul.max-operande", ...)
  |-- Exécute Calculatrice.somme(8, 2) -> 10
  |-- (Si erreur : CalculGrpcConfig -> Status.INVALID_ARGUMENT "Erreur : ...")
  |-- responseObserver.onNext(CalculReponse{resultat=10.0, port=...}) + onCompleted()
  v
historique-service (:8082)
  |-- Enregistre op.setResultat(10.0) via OperationService (id=1)
  |-- Construit Location: http://localhost:8888/historique-service/operations/1
  '-- Retourne HTTP 201 Created + JSON Operation
  v
gateway-service (:8888) -> Retransmet HTTP 201 Created au Client REST
```

### 3. Coexistence des ports HTTP/REST et gRPC sur une même machine
Les 6 processus Java utilisent **8 ports TCP distincts** sans conflit :
- `eureka-service` (`8761`), `config-service` (`9999`), `historique-service` (`8082`), `gateway-service` (`8888`).
- `calcul-service` instance 1 ouvre Tomcat sur `8081` (REST, Actuator, Swagger) et Netty gRPC sur `9091`.
- `calcul-service` instance 2 ouvre Tomcat sur `8083` et Netty gRPC sur `9093` via `--server.port=8083 --spring.grpc.server.port=9093`.

### 4. Rôle comparé des dépendances dans les `pom.xml`
- `calcul-service/pom.xml` : `spring-grpc-server-spring-boot-starter` (démarre le serveur Netty gRPC et scanne `@GrpcService`) + `grpc-services` (Server Reflection + Health) + `protobuf-maven-plugin` (`4.0.3`).
- `historique-service/pom.xml` : `spring-grpc-client-spring-boot-starter` (fournit `GrpcChannelFactory` et l'infrastructure client gRPC) + `protobuf-maven-plugin` (`4.0.3`), tout en conservant `spring-cloud-starter-openfeign` pour référence.
- Les deux modules importent le BOM `spring-grpc-dependencies:1.0.3` dans `<dependencyManagement>`.

### 5. Pourquoi publier `grpc.port` dans `eureka.instance.metadata-map` plutôt que comme port principal Eureka ?
Le champ `<port>` principal d'Eureka (`8081`/`8083`) doit rester le port HTTP/REST car `gateway-service` (`lb://CALCUL-SERVICE`), `CalculController`, Swagger (`/docs/calcul`) et Actuator (`/actuator/refresh`) utilisent HTTP. `metadata-map.grpc.port` transporte le port gRPC en parallèle sans casser le routage HTTP existant.

### 6. Intérêt et limites du cache `ConcurrentHashMap<String, ManagedChannel>` et du Round-Robin `AtomicInteger`
- **Intérêt :** réutiliser les canaux HTTP/2 réduit drastiquement la latence (pas de handshake TCP/HTTP/2 à chaque requête), et `ConcurrentHashMap` + `AtomicInteger` assurent la sûreté multi-thread.
- **Limite :** si une instance change d'adresse ou est arrêtée définitivement, son ancien `ManagedChannel` reste en mémoire sans appel explicite à `channel.shutdown()` ; en production, on combinerait cela avec un nettoyage périodique ou un *NameResolver* gRPC adossé à Eureka.

### 7. `@RefreshScope` vs `Environment` dans `calcul-service`
`CalculController` et `ConfigController` utilisent `@RefreshScope` car ce sont des contrôleurs Spring MVC standards compatibles avec les proxies CGLIB. `CalculGrpcService`, lui, doit exposer directement l'instance `BindableService` au serveur gRPC ; lire `env.getProperty("calcul.max-operande", ...)` à chaque requête garantit une mise à jour immédiate après `/actuator/refresh` sans proxy `@RefreshScope`.

### 8. Propagation des erreurs de bout en bout (`calcul-service` $\rightarrow$ `historique-service` $\rightarrow$ client)
1. `Calculatrice` / `CalculGrpcService` lève `ArithmeticException` ou `IllegalArgumentException`.
2. `CalculGrpcConfig` (`GrpcExceptionHandler`) convertit l'exception en `Status.INVALID_ARGUMENT` (`"Erreur : ..."`).
3. `CalculGrpcClient` laisse remonter `StatusRuntimeException`.
4. `OperationController` traduit `INVALID_ARGUMENT` en `400 Bad Request`, toute autre `StatusRuntimeException` en `503 Service Unavailable`, et `IllegalStateException` (annuaire vide) en `503 Service Unavailable`.

### 9. Règles d'évolution du contrat `calcul.proto`
Pour faire évoluer `calcul.proto` sans casser les clients existants :
- Ne jamais modifier le type ou réutiliser le numéro de champ (`= 1..5`) d'un champ existant.
- Ajouter de nouveaux champs uniquement avec de nouveaux numéros (en proto3, les champs absents prennent leur valeur par défaut).
- Garder `calcul.proto` strictement synchronisé entre `calcul-service` et `historique-service` (ou le placer dans un module Maven `calcul-proto` partagé en production).

### 10. Pertinence de l'architecture hybride REST en bordure + gRPC en interne
Ce patron (*Edge REST/JSON + Internal gRPC*) tire parti des deux mondes : la passerelle (`8888`) offre une API REST/Swagger universelle aux clients externes, tandis que les échanges internes à forte fréquence bénéficient du typage strict, du multiplexage HTTP/2 et de la compacité binaire de Protobuf.

### 11. Les 4 modes d'appel gRPC et cas d'usage du Server Streaming (`Table`)
gRPC supporte 4 modes : **Unary** (`Calculer`), **Server Streaming** (`Table`), **Client Streaming** et **Bidirectional Streaming**. Le *Server Streaming* permet d'envoyer des résultats incrémentaux dès qu'ils sont produits (ici toutes les `500 ms` dans `CalculGrpcService.table`) sans attendre la fin complète du calcul ni multiplier les requêtes HTTP.

### 12. Compilation et exécution complète sans IntelliJ IDEA (Maven / Java)

Depuis `c:/9raya/TP-MicroServ/TP6/calculatrice-spring-cloud/` :

```powershell
# 1. Compiler les 5 modules, générer les sources Protobuf et exécuter les tests unitaires (10/10)
mvn clean package
```

*(Pour sauter les tests lors d'un repackage rapide : `mvn clean package -DskipTests`.)*

Lancer ensuite les **6 instances** dans 6 terminaux distincts, dans l'ordre suivant :

```powershell
# Terminal 1 : Eureka Server (8761)
java -jar eureka-service\target\eureka-service-0.0.1-SNAPSHOT.jar

# Terminal 2 : Config Server (9999)
java -jar config-service\target\config-service-0.0.1-SNAPSHOT.jar

# Terminal 3 : calcul-service instance 1 (REST 8081, gRPC 9091)
java -jar calcul-service\target\calcul-service-0.0.1-SNAPSHOT.jar

# Terminal 4 : calcul-service instance 2 (REST 8083, gRPC 9093)
java -jar calcul-service\target\calcul-service-0.0.1-SNAPSHOT.jar --server.port=8083 --spring.grpc.server.port=9093

# Terminal 5 : historique-service (REST 8082)
java -jar historique-service\target\historique-service-0.0.1-SNAPSHOT.jar

# Terminal 6 : gateway-service (REST 8888)
java -jar gateway-service\target\gateway-service-0.0.1-SNAPSHOT.jar
```

*(Vérifier que `config-service/src/main/resources/application.properties` pointe vers `file:///C:/9raya/TP-MicroServ/TP6/calculatrice-config-repo`.)*

---

## 4. Historique Git du dépôt de configuration

Le dépôt externe `calculatrice-config-repo` (incluant son dossier `.git/` complet) est également archivé dans [`calculatrice-spring-cloud/calculatrice-config-repo.zip`](calculatrice-spring-cloud/calculatrice-config-repo.zip).

Sortie exacte de `git -C calculatrice-config-repo log --oneline` :

```text
efb2c3d Port gRPC de calcul-service publie dans Eureka
ee46e00 Reset historique-service pour TP6
8ff5364 Abaissement historique et mise a jour equipe
530f6ce Augmentation limite calculatrice a 2000
9554b5f Configuration initiale de la calculatrice
```

---

## 5. Tableaux de tests (C.5, D.4, E.1, E.2 et E.3)

### Étape C.5 — Vérification Eureka & appels gRPC directs (`localhost:9091` / `9093`)

| N° | Requête / Cible | Statut gRPC / HTTP | Réponse attendue / observée | Instance ayant tracé |
|:--:|---|---|---|---|
| **1** | `GET http://localhost:8761/eureka/apps/CALCUL-SERVICE` | `200 OK` (HTTP) | XML des 2 instances avec `<grpc.port>9091</grpc.port>` et `<grpc.port>9093</grpc.port>` | `eureka-service:8761` |
| **2** | Server Reflection sur `localhost:9091` et `:9093` | `0 OK` (gRPC) | Services listés : `calcul.Calcul`, `grpc.health.v1.Health`, `grpc.reflection.v1.ServerReflection` | `:9091` / `:9093` |
| **3** | Postman gRPC `localhost:9091` `calcul.Calcul/Calculer`<br>`{"operateur":"somme","a":8,"b":2}` | `0 OK` (gRPC) | `{"operateur":"somme","a":8,"b":2,"resultat":10.0,"port":8081}` | `[calcul-service:8081] gRPC somme 8,2` |
| **4** | Postman gRPC `localhost:9093` `calcul.Calcul/Calculer`<br>`{"operateur":"produit","a":6,"b":7}` | `0 OK` (gRPC) | `{"operateur":"produit","a":6,"b":7,"resultat":42.0,"port":8083}` | `[calcul-service:8083] gRPC produit 6,7` |
| **5** | Postman gRPC `localhost:9091` `calcul.Calcul/Calculer`<br>`{"operateur":"division","a":7,"b":0}` | `3 INVALID_ARGUMENT` (gRPC) | `Erreur : Division par 0 impossible` | `[calcul-service:8081] gRPC division 7,0` |
| **6** | Postman gRPC `localhost:9091` `calcul.Calcul/Calculer`<br>`{"operateur":"somme","a":5000,"b":1}` | `3 INVALID_ARGUMENT` (gRPC) | `Erreur : operande hors limite (max 2000)` | Vérifié avant calcul sur `:9091` |

### Étape D.4 — Tests REST via `historique-service` (`8082`) et `gateway-service` (`8888`)

| N° | Requête | Statut HTTP | Réponse attendue / observée | Instance ayant tracé |
|:--:|---|---|---|
| **1** | `POST http://localhost:8082/operations`<br>`{"operateur":"somme","a":8,"b":2}` | `201 Created` | `{"id":1,"operateur":"somme","a":8,"b":2,"resultat":10.0}` | `historique-service` $\rightarrow$ `9093` puis `9091` (Round-Robin) |
| **2** | `POST http://localhost:8888/historique-service/operations`<br>`{"operateur":"produit","a":6,"b":7}` | `201 Created` | `{"id":2,"operateur":"produit","a":6,"b":7,"resultat":42.0}` (`Location` sur `:8888`) | `gateway-service` $\rightarrow$ `historique-service` $\rightarrow$ instance suivante (`9091` / `9093`) |
| **3** | `POST http://localhost:8082/operations`<br>`{"operateur":"division","a":7,"b":0}` | `400 Bad Request` | `{"erreur":"Erreur : Division par 0 impossible"}` | `historique-service` $\rightarrow$ `calcul-service` (`INVALID_ARGUMENT`) |
| **4** | `POST http://localhost:8082/operations`<br>`{"operateur":"somme","a":5000,"b":1}` | `400 Bad Request` | `{"erreur":"Erreur : operande hors limite (max 2000)"}` | `historique-service` $\rightarrow$ `calcul-service` (`INVALID_ARGUMENT`) |
| **5** | `POST http://localhost:8082/operations`<br>`{"operateur":"modulo","a":5,"b":2}` | `400 Bad Request` | `{"erreur":"Operateur inconnu : modulo"}` | `OperationController` (filtré avant gRPC) |
| **6** | Boucle 1..10 `POST /operations` après arrêt d'une instance (D.5) | `201 Created` ($\times 10$) | `{"id":2..11,"operateur":"somme","a":1,"b":2,"resultat":3.0}` | L'instance `calcul-service` restante uniquement |

### Étape E.1 — Vérification de la limite initiale (`2000`) et préparation Config Server

| N° | Requête | Statut HTTP | Réponse attendue / observée | Instance ayant tracé |
|:--:|---|---|---|
| **1** | `GET http://localhost:9999/calcul-service/default` | `200 OK` | `calcul.max-operande=2000`, `eureka.instance.metadata-map.grpc.port=${spring.grpc.server.port}` | `config-service:9999` |
| **2** | `GET http://localhost:8081/calcul/config` | `200 OK` | JSON `{"service":"calcul-service","port":8081,"profil":"default","maxOperande":2000,...}` | `calcul-service:8081` |
| **3** | `POST http://localhost:8082/operations` avec `{"operateur":"somme","a":600,"b":1}` | `201 Created` | `{"id":...,"operateur":"somme","a":600,"b":1,"resultat":601.0}` (`600 <= 2000`) | `historique-service` $\rightarrow$ `9091` / `9093` |

### Étape E.2 — Refresh dynamique (`calcul.max-operande=500`) sans `@RefreshScope` sur gRPC

| N° | Requête | Statut HTTP | Réponse attendue / observée | Instance ayant tracé |
|:--:|---|---|---|
| **1** | Commit `calcul.max-operande=500` dans `calculatrice-config-repo`, puis `POST http://localhost:8081/actuator/refresh` | `200 OK` | `["calcul.max-operande"]` (environnement `8081` actualisé) | `calcul-service:8081` |
| **2** | `POST http://localhost:8083/actuator/refresh` | `200 OK` | `["calcul.max-operande"]` (environnement `8083` actualisé) | `calcul-service:8083` |
| **3** | `POST http://localhost:8082/operations` avec `{"operateur":"somme","a":600,"b":1}` | `400 Bad Request` | `{"erreur":"Erreur : operande hors limite (max 500)"}` (appliqué immédiatement par `Environment` dans `CalculGrpcService`) | `historique-service` $\rightarrow$ `9091` / `9093` |
| **4** | `POST http://localhost:8082/operations` avec `{"operateur":"somme","a":400,"b":1}` | `201 Created` | `{"id":...,"operateur":"somme","a":400,"b":1,"resultat":401.0}` | `historique-service` $\rightarrow$ `9091` / `9093` |

*(Pour garder le dépôt propre après vérification, `calcul.max-operande` a ensuite été rétabli à `2000`, commit `efb2c3d`.)*

### Étape E.3 — Server Streaming `calcul.Calcul/Table`

| N° | Requête gRPC | Statut gRPC | Réponse observée | Instance ayant tracé |
|:--:|---|---|---|---|
| **1** | `localhost:9091` `calcul.Calcul/Table` `{"a":7,"b":10}` | `0 OK` | Flux de 10 messages `CalculReponse` (`7, 14, ..., 70`, `port=8081`) reçus en `5023 ms` (~500 ms/élément) | `calcul-service:9091` |
| **2** | `localhost:9093` `calcul.Calcul/Table` `{"a":7,"b":4}` | `0 OK` | Flux de 4 messages `CalculReponse` (`7, 14, 21, 28`, `port=8083`) reçus en `2010 ms` | `calcul-service:9093` |

---
