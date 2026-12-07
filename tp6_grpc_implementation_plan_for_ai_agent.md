# TP6 Implementation Plan — gRPC & Protocol Buffers (Calculatrice Microservices)

> **Target Audience:** AI Coding Agent (GitHub Copilot Agent in IntelliJ IDEA) & Developer
>
> **Base Project:** TP5 (`calculatrice-spring-cloud` — Spring Boot `4.0.9`, Spring Cloud `2025.1.x`, JDK `21+`, Maven `3.9+`) + sibling Git repo `../calculatrice-config-repo`
>
> **Goal:** Add a gRPC server (`9091` / `9093`) to `calcul-service`, publish its gRPC port in Eureka metadata via Spring Cloud Config, and replace OpenFeign calls in `historique-service` with a gRPC client (`CalculGrpcClient`) using `DiscoveryClient` and round-robin load balancing.

---

## 0. Agent Guardrails (Strict Rules)

1. **Do NOT modify** `eureka-service`, `config-service`, `gateway-service`, `CalculController.java`, or `Calculatrice.java`.
2. **Do NOT delete** `CalculClient.java` or the OpenFeign dependency in `historique-service` — keep them unused for TP6 comparison questions.
3. **Do NOT add `@RefreshScope`** to `CalculGrpcService` — Spring gRPC requires the real `BindableService` bean (not a proxy). Read `calcul.max-operande` dynamically from `org.springframework.core.env.Environment` on each call instead.
4. **Do NOT add `<version>` tags** to `org.springframework.grpc` or `io.grpc` dependencies inside `<dependencies>` — manage them via the `spring-grpc-dependencies` BOM (`1.0.3`). Only `<properties>` and `<build><plugins>` use explicit version numbers.
5. **Do NOT commit `target/`** — generated Protobuf classes live in `target/generated-sources/protobuf` and must stay ignored by Git.
6. **Keep exact package names, error strings, log formats, and HTTP/gRPC status codes** so all TP6 test tables match.

---

## Phase 0 — Reset TP5 State (Prerequisites)

Before starting TP6, reset the external config repo (`../calculatrice-config-repo`) from the end of TP5:

1. In `../calculatrice-config-repo/historique-service.properties`, set:
   ```properties
   historique.max-operations=50
   historique.message=Configuration par defaut (profil default)
   ```
   Keep `calcul.max-operande=2000` in `../calculatrice-config-repo/calcul-service.properties`.
2. Commit the reset in `../calculatrice-config-repo`:
   ```bash
   git add .
   git commit -m "Reset historique-service pour TP6"
   ```
3. In IntelliJ Run Configurations (`Run > Edit Configurations...`), remove `--spring.profiles.active=...` from `CalculServiceApplication` and `HistoriqueServiceApplication`.

---

## Phase 1 — Protobuf Contract & Maven Build (`calcul-service`)

### Step 1.1 — Create `calcul-service/src/main/proto/calcul.proto`

```protobuf
syntax = "proto3";

option java_multiple_files = true;
option java_package = "com.exemple.calcul.grpc";
option java_outer_classname = "CalculProto";

package calcul;

service Calcul {
  rpc Calculer (CalculRequest) returns (CalculReponse);
}

message CalculRequest {
  string operateur = 1; // somme, soustraction, produit ou division
  int32 a = 2;
  int32 b = 3;
}

message CalculReponse {
  string operateur = 1;
  int32 a = 2;
  int32 b = 3;
  double resultat = 4;
  int32 port = 5;
}
```

### Step 1.2 — Update `calcul-service/pom.xml`

Keep all existing TP4/TP5 dependencies and plugins, and add:

1. **Inside `<properties>`:**
   ```xml
   <spring-grpc.version>1.0.3</spring-grpc.version>
   <protobuf.version>4.33.4</protobuf.version>
   <grpc.version>1.77.1</grpc.version>
   ```
2. **Inside `<dependencies>`:**
   ```xml
   <dependency>
       <groupId>org.springframework.grpc</groupId>
       <artifactId>spring-grpc-server-spring-boot-starter</artifactId>
   </dependency>
   <dependency>
       <groupId>io.grpc</groupId>
       <artifactId>grpc-services</artifactId>
   </dependency>
   ```
3. **Inside `<dependencyManagement><dependencies>`:**
   ```xml
   <dependency>
       <groupId>org.springframework.grpc</groupId>
       <artifactId>spring-grpc-dependencies</artifactId>
       <version>${spring-grpc.version}</version>
       <type>pom</type>
       <scope>import</scope>
   </dependency>
   ```
4. **Inside `<build><plugins>`:**
   ```xml
   <plugin>
       <groupId>io.github.ascopes</groupId>
       <artifactId>protobuf-maven-plugin</artifactId>
       <version>4.0.3</version>
       <configuration>
           <protocVersion>${protobuf.version}</protocVersion>
           <binaryMavenPlugins>
               <binaryMavenPlugin>
                   <groupId>io.grpc</groupId>
                   <artifactId>protoc-gen-grpc-java</artifactId>
                   <version>${grpc.version}</version>
                   <options>@generated=omit</options>
               </binaryMavenPlugin>
           </binaryMavenPlugins>
       </configuration>
       <executions>
           <execution>
               <goals>
                   <goal>generate</goal>
               </goals>
           </execution>
       </executions>
   </plugin>
   ```

### Step 1.3 — Compile & Verify Generated Code

Run in `calcul-service/`:
```bash
mvn clean compile
```
Verify 6 files are generated in `calcul-service/target/generated-sources/protobuf/com/exemple/calcul/grpc/` (`CalculGrpc.java`, `CalculRequest.java`, `CalculReponse.java`, `CalculRequestOrBuilder.java`, `CalculReponseOrBuilder.java`, `CalculProto.java`).

---

## Phase 2 — Implement gRPC Server (`calcul-service`)

### Step 2.1 — Create `calcul-service/src/main/java/com/exemple/calcul/rpc/CalculGrpcService.java`

*(Check the exact package of `Calculatrice` in `calcul-service` and adjust its import if needed.)*

```java
package com.exemple.calcul.rpc;

import com.exemple.calcul.Calculatrice;
import com.exemple.calcul.grpc.CalculGrpc;
import com.exemple.calcul.grpc.CalculReponse;
import com.exemple.calcul.grpc.CalculRequest;
import io.grpc.stub.StreamObserver;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.grpc.server.service.GrpcService;

@GrpcService
public class CalculGrpcService extends CalculGrpc.CalculImplBase {

    private final Calculatrice calculService;
    private final Environment env;

    @Value("${server.port}")
    private int port;

    public CalculGrpcService(Calculatrice calculService, Environment env) {
        this.calculService = calculService;
        this.env = env;
    }

    private void verifierLimite(int a, int b) {
        int max = env.getProperty("calcul.max-operande", Integer.class, Integer.MAX_VALUE);
        if (Math.abs(a) > max || Math.abs(b) > max) {
            throw new IllegalArgumentException("operande hors limite (max " + max + ")");
        }
    }

    @Override
    public void calculer(CalculRequest request, StreamObserver<CalculReponse> responseObserver) {
        String op = request.getOperateur();
        int a = request.getA();
        int b = request.getB();

        verifierLimite(a, b);
        System.out.println("[calcul-service:" + port + "] gRPC " + op + " " + a + "," + b);

        double resultat = switch (op) {
            case "somme" -> calculService.somme(a, b);
            case "soustraction" -> calculService.soustraction(a, b);
            case "produit" -> calculService.produit(a, b);
            case "division" -> calculService.division(a, b);
            default -> throw new IllegalArgumentException("Operateur inconnu : " + op);
        };

        CalculReponse reponse = CalculReponse.newBuilder()
                .setOperateur(op)
                .setA(a)
                .setB(b)
                .setResultat(resultat)
                .setPort(port)
                .build();

        responseObserver.onNext(reponse);
        responseObserver.onCompleted();
    }
}
```

### Step 2.2 — Create `calcul-service/src/main/java/com/exemple/calcul/rpc/CalculGrpcConfig.java`

```java
package com.exemple.calcul.rpc;

import io.grpc.Status;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.grpc.server.exception.GrpcExceptionHandler;

@Configuration
public class CalculGrpcConfig {

    @Bean
    GrpcExceptionHandler calculExceptionHandler() {
        return exception -> {
            if (exception instanceof ArithmeticException
                    || exception instanceof IllegalArgumentException) {
                return Status.INVALID_ARGUMENT
                        .withDescription("Erreur : " + exception.getMessage())
                        .asException();
            }
            return null;
        };
    }
}
```

### Step 2.3 — Configure gRPC Port & Eureka Metadata

1. **Append to `calcul-service/src/main/resources/application.properties`:**
   ```properties
   # Serveur gRPC (Netty)
   spring.grpc.server.port=9091
   ```
2. **Append to `../calculatrice-config-repo/calcul-service.properties` and commit:**
   ```properties
   # Publication du port gRPC dans l'annuaire Eureka
   eureka.instance.metadata-map.grpc.port=${spring.grpc.server.port}
   ```
   ```bash
   git add .
   git commit -m "Port gRPC de calcul-service publie dans Eureka"
   ```

---

## Phase 3 — Implement gRPC Client (`historique-service`)

### Step 3.1 — Update `historique-service/pom.xml`

Keep all existing TP4/TP5 dependencies (including OpenFeign) and add:
1. Same `<properties>` (`spring-grpc.version`, `protobuf.version`, `grpc.version`).
2. **Inside `<dependencies>`:**
   ```xml
   <dependency>
       <groupId>org.springframework.grpc</groupId>
       <artifactId>spring-grpc-client-spring-boot-starter</artifactId>
   </dependency>
   ```
3. Same `<dependencyManagement>` BOM (`spring-grpc-dependencies`).
4. Same `<build><plugins>` `protobuf-maven-plugin` configuration.

### Step 3.2 — Copy Contract & Compile

Copy `calcul-service/src/main/proto/calcul.proto` verbatim to `historique-service/src/main/proto/calcul.proto`, then run:
```bash
mvn clean compile
```

### Step 3.3 — Create `historique-service/src/main/java/com/exemple/historique/client/CalculGrpcClient.java`

```java
package com.exemple.historique.client;

import com.exemple.calcul.grpc.CalculGrpc;
import com.exemple.calcul.grpc.CalculReponse;
import com.exemple.calcul.grpc.CalculRequest;
import io.grpc.ManagedChannel;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.grpc.client.GrpcChannelFactory;
import org.springframework.stereotype.Service;

@Service
public class CalculGrpcClient {

    private static final String SERVICE = "calcul-service";

    private final DiscoveryClient discoveryClient;
    private final GrpcChannelFactory channelFactory;
    private final Map<String, ManagedChannel> canaux = new ConcurrentHashMap<>();
    private final AtomicInteger compteur = new AtomicInteger();

    public CalculGrpcClient(DiscoveryClient discoveryClient, GrpcChannelFactory channelFactory) {
        this.discoveryClient = discoveryClient;
        this.channelFactory = channelFactory;
    }

    public CalculReponse calculer(String operateur, int a, int b) {
        List<ServiceInstance> instances = discoveryClient.getInstances(SERVICE);
        if (instances.isEmpty()) {
            throw new IllegalStateException("Aucune instance de " + SERVICE + " dans l'annuaire");
        }

        ServiceInstance instance = instances.get(
                Math.floorMod(compteur.getAndIncrement(), instances.size()));

        String portGrpc = instance.getMetadata().getOrDefault("grpc.port", "9090");
        String adresse = instance.getHost() + ":" + portGrpc;

        ManagedChannel canal = canaux.computeIfAbsent(adresse, channelFactory::createChannel);

        CalculRequest requete = CalculRequest.newBuilder()
                .setOperateur(operateur)
                .setA(a)
                .setB(b)
                .build();

        System.out.println("[historique-service] gRPC -> " + adresse + " : " + operateur);
        return CalculGrpc.newBlockingStub(canal).calculer(requete);
    }
}
```

### Step 3.4 — Update `historique-service/src/main/java/com/exemple/historique/controller/OperationController.java`

1. Replace `private final CalculClient calculClient;` with `private final CalculGrpcClient calculGrpcClient;` (and update constructor if explicit).
2. Replace `import feign.FeignException;` with:
   ```java
   import com.exemple.calcul.grpc.CalculReponse;
   import io.grpc.Status;
   import io.grpc.StatusRuntimeException;
   ```
3. Replace the private `calculer(Operation op)` method with:
   ```java
   private ResponseEntity<Object> calculer(Operation op) {
       if (!OPERATEURS.contains(op.getOperateur())) {
           return ResponseEntity.badRequest()
                   .body(Map.of("erreur", "Operateur inconnu : " + op.getOperateur()));
       }
       try {
           CalculReponse reponse = calculGrpcClient.calculer(
                   op.getOperateur(), op.getA(), op.getB());
           op.setResultat(reponse.getResultat());
           return null;
       } catch (StatusRuntimeException e) {
           if (e.getStatus().getCode() == Status.Code.INVALID_ARGUMENT) {
               return ResponseEntity.badRequest()
                       .body(Map.of("erreur", e.getStatus().getDescription()));
           }
           return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                   .body(Map.of("erreur", "calcul-service injoignable (gRPC "
                           + e.getStatus().getCode() + ")"));
       } catch (IllegalStateException e) {
           return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                   .body(Map.of("erreur", e.getMessage()));
       }
   }
   ```

---

## Phase 4 — Server Streaming Extension (Step E.3)

1. In **both** `calcul-service/src/main/proto/calcul.proto` and `historique-service/src/main/proto/calcul.proto`, add to `service Calcul`:
   ```protobuf
   rpc Table (CalculRequest) returns (stream CalculReponse);
   ```
2. Run `mvn clean compile` from the root `calculatrice-spring-cloud` directory.
3. In `CalculGrpcService.java`, override `table`:
   ```java
   @Override
   public void table(CalculRequest request, StreamObserver<CalculReponse> responseObserver) {
       int a = request.getA();
       for (int i = 1; i <= request.getB(); i++) {
           responseObserver.onNext(CalculReponse.newBuilder()
                   .setOperateur("produit")
                   .setA(a)
                   .setB(i)
                   .setResultat(calculService.produit(a, i))
                   .setPort(port)
                   .build());
           try {
               Thread.sleep(500);
           } catch (InterruptedException e) {
               Thread.currentThread().interrupt();
           }
       }
       responseObserver.onCompleted();
   }
   ```

---

## Phase 5 — Build, Run & Verification Checklist

### Build All Modules
```bash
mvn clean package -DskipTests
```

### Startup Order (6 Instances)
1. `eureka-service` (`8761`)
2. `config-service` (`9999`)
3. `calcul-service` instance 1 (REST `8081`, gRPC `9091`)
4. `calcul-service` instance 2 (`--server.port=8083 --spring.grpc.server.port=9093`)
5. `historique-service` (`8082`)
6. `gateway-service` (`8888`)

### Key Verification Checks
- [ ] `http://localhost:8761/eureka/apps/CALCUL-SERVICE` shows `<grpc.port>9091</grpc.port>` and `<grpc.port>9093</grpc.port>`.
- [ ] **Postman gRPC (`localhost:9091` & `9093`):** Server reflection lists `calcul.Calcul/Calculer` and `calcul.Calcul/Table`; division by 0 returns `3 INVALID_ARGUMENT` with `Erreur : Division par 0 impossible`; `Table` (`a=7, b=10`) streams 10 responses every 500 ms.
- [ ] **Swagger UI (`8082` & `8888`):** `POST /operations` alternates gRPC calls between `9091` and `9093`.
- [ ] **Live Refresh (Step E.2):** Updating `calcul.max-operande=500` in Git and calling `POST /actuator/refresh` applies immediately to gRPC calls without restart.
- [ ] **Deliverables:** Zip `calculatrice-config-repo` (including `.git/`), update `README.md` with `git log --oneline`, written answers (Parts A–E & Synthesis 1–12), test tables, and required screenshots.