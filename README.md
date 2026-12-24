# IBM Instana Self-Hosted (Custom Edition) en IBM Power

### Parte 2: almacenamiento, prerrequisitos e instalación de Instana sobre OpenShift Single Node en Power10

> **Guía de laboratorio basada en una instalación real (diciembre de 2026).** No es documentación oficial de IBM ni de Red Hat.
> Perfil **demo / PoC**: un solo nodo, sin alta disponibilidad. Para producción, revisa la sección [PoC vs. producción](#25-poc-vs-producción).
>
> **Punto de partida:** un OpenShift 4.x en Power (ppc64le) ya funcionando, con acceso de `cluster-admin`. En un cliente, normalmente ese OpenShift lo entrega el cliente y esta guía empieza ahí.
> ¿No tienes uno y quieres armar tu propio laboratorio? La **Parte 1** explica cómo instalar OpenShift Single Node en PowerVS sin consola ni ISO.
>
> Autora: Vicky ([@vickytos](https://github.com/vickytos)) · Hecho con muchas horas de troubleshooting 💜

---

## Índice

1. [Qué vamos a construir](#1-qué-vamos-a-construir)
2. [Prerrequisitos](#2-prerrequisitos)
   - [2.1 Hardware](#21-hardware) · [2.2 Almacenamiento](#22-almacenamiento) · [2.3 Red](#23-red) · [2.4 Seguridad](#24-seguridad) · [2.5 PoC vs. producción](#25-poc-vs-producción) · [2.6 Software en tu laptop](#26-software-en-tu-laptop) · [2.7 Licencias](#27-licencias) · [2.8 Checklist](#28-checklist-de-pre-instalación)
3. [Paso 1 – Almacenamiento con LVM Storage](#paso-1--almacenamiento-con-lvm-storage-lvms)
4. [Paso 2 – Ajuste de red (MTU) en PowerVS](#paso-2--ajuste-de-red-mtu-en-powervs)
5. [Paso 3 – Preparar el repositorio de IBM](#paso-3--preparar-el-repositorio-de-ibm)
6. [Paso 4 – Verificar las imágenes contra el registro](#paso-4--verificar-las-imágenes-contra-el-registro)
7. [Paso 5 – Generar los `custom-values.yaml`](#paso-5--generar-los-custom-valuesyaml)
8. [Paso 6 – Instalar los datastores, uno a la vez](#paso-6--instalar-los-datastores-uno-a-la-vez)
9. [Paso 7 – Instalar el backend de Instana](#paso-7--instalar-el-backend-de-instana)
10. [Paso 8 – Entrar a la UI](#paso-8--entrar-a-la-ui)
11. [Paso 9 – OTLP y colectores en otros clusters](#paso-9--otlp-y-colectores-en-otros-clusters)
12. [Pruebas de rendimiento](#pruebas-de-rendimiento)
13. [Troubleshooting](#troubleshooting)
14. [Notas de aprendizaje](#notas-de-aprendizaje)
15. [Versiones probadas](#versiones-probadas)
16. [Siguientes pasos](#siguientes-pasos)

### Archivos de este repositorio

| Archivo | Para qué |
|---|---|
| `scripts/verificar-imagenes.sh` | Revisa en el registro de Instana que cada imagen exista y tenga ppc64le |
| `scripts/crear-custom-values.sh` | Genera todos los `custom-values.yaml` para Power + SNO (perfil demo), con las correcciones ya incluidas |
| `manifests/lvmcluster.yaml` | LVMCluster para LVMS sobre un LUN SAN multipath |
| `manifests/99-master-mss-clamp.yaml` | MachineConfig que corrige el "agujero negro" de MTU en PowerVS |
| `manifests/fio-prueba-disco.yaml` | Prueba de rendimiento del disco (IOPS, MB/s y fsync) |
| `resultados/` | Salidas crudas de las pruebas de rendimiento, con fecha |
| `.gitignore` | Evita subir llaves, contraseñas y credenciales |

---

## 1. Qué vamos a construir

```
┌─────────────────────────── LPAR IBM Power10 (PowerVS) ───────────────────────────┐
│  RHCOS + OpenShift 4.20 Single Node (Parte 1)                                    │
│                                                                                  │
│  ┌──────────── Instana backend ────────────┐   ┌──────────── Datastores ──────┐  │
│  │ operator · core · unit/tenant · gateway │──▶│ Kafka      → entrada         │  │
│  │ Routes: UI · agent · OTLP               │   │ Postgres   → configuración   │  │
│  └─────────────────────────────────────────┘   │ Cassandra  → métricas        │  │
│                                                │ BeeInstana → métricas infra  │  │
│                                                │ ClickHouse → trazas y logs   │  │
│                                                │ Elastic    → eventos/búsqueda│  │
│                                                └──────────────────────────────┘  │
│                    LVM Storage (StorageClass lvms-vg1) sobre LUN SAN de 2 TB      │
└──────────────────────────────────────────────────────────────────────────────────┘
```

### Qué hace cada pieza

En Custom Edition, el operador de Instana **no** instala las bases de datos: se instalan aparte, con sus propios operadores. Cada una hace lo que mejor sabe:

| Componente | Qué es | Qué hace en Instana |
|---|---|---|
| **Kafka** | Mensajería | Puerta de entrada: recibe todo lo que mandan los agentes y lo reparte. Amortigua los picos |
| **Postgres** | Base relacional | Configuración: usuarios, tenants, permisos, alertas, dashboards |
| **Cassandra** | NoSQL distribuida | Métricas y *snapshots* del estado de cada entidad (hosts, contenedores, JVMs…) |
| **BeeInstana** | Motor de series de tiempo | Métricas de infraestructura a gran escala |
| **ClickHouse** | Base **columnar** analítica | Llamadas y trazas (*Application Analytics*), logs, EUM. La que más disco usa |
| **Elasticsearch** | Motor de búsqueda | Eventos, issues, incidentes y búsqueda de entidades |
| **Raw spans** (PVC) | Almacén de objetos | El detalle completo de cada traza |

> 💡 **Para tus pitches:** *"Kafka recibe, Cassandra y BeeInstana guardan métricas, ClickHouse analiza trazas y logs, Elasticsearch indexa eventos, Postgres guarda la configuración."* Así respondes a *"¿por qué Instana necesita tantas bases de datos?"*.

---

## 2. Prerrequisitos

### 2.1 Hardware

**Referencia oficial:** los requisitos *single-node* de Instana (Standard Edition, versión 1.0.329). Standard Edition no corre en Power, pero el backend y los datastores son los mismos, así que sus números son la mejor referencia:

| Perfil | Cores | RAM | Disco total | IOPS mín. | Throughput mín. |
|---|---|---|---|---|---|
| **demo** | 16 | 64 GB | 1.45 TB | 1,000 | 125 MB/s |
| **production – Small** | 28 | 112 GB | 3.95 TB | 3,000 | 250 MB/s |
| **production – Large** | 56 | 224 GB | 7.9 TB | 3,000 | 250 MB/s |

Reparto del disco por tipo de dato:

| Directorio | Qué guarda | demo | prod Small |
|---|---|---|---|
| Data | Elasticsearch, Postgres, Kafka | 150 GB | 500 GB |
| Metrics | Cassandra, BeeInstana | 300 GB | 1,000 GB |
| Analytics | ClickHouse | 500 GB | 1,200 GB |
| Objects | Raw spans, EUM, Synthetics | 250 GB | 1,000 GB |

**El ambiente donde se probó esta guía:**

| Recurso | Valor |
|---|---|
| Plataforma | IBM Power Virtual Server (PowerVS), POWER10 |
| CPU | 17 cores compartidos *uncapped* (hasta 33), SMT8 = 136 hilos |
| RAM | 512 GB |
| Disco OpenShift | LUN de ~1.1 TB, Tier 3 |
| Disco Instana | LUN de ~2 TB, Tier 3, multipath |

> ⚠️ **"Cores" no es lo mismo en Power.** Las tablas de Instana están pensadas en x86, donde normalmente se cuentan vCPUs (hilos). Un core POWER10 con SMT8 rinde bastante más que un vCPU x86.
>
> ⚠️ **Suma lo que consume OpenShift.** Un SNO usa varios cores y unos 16-32 GB solo para la plataforma. Standard Edition corre sobre k3s, que es mucho más ligero.

#### Requerimiento para una PoC en Power (medido, no copiado de x86)

IBM no publica una tabla de Instana para Power, así que esta se armó **midiendo en el ambiente de esta guía**: OpenShift SNO con Instana más su propio agente instalado (Instana monitoreándose a sí mismo), durante más de 24 horas, en diciembre de 2026. El detalle está en [Consumo real](#consumo-real-con-instana-corriendo).

| Recurso | Medido | **Mínimo para PoC en Power** | Por qué |
|---|---|---|---|
| CPU | Promedio **9.5** cores físicos, pico **11.3** (`lparstat`, physc) | **12 cores de entitlement**, shared *uncapped*, con al menos **16 procesadores virtuales**, SMT8 | El entitlement cubre el promedio con margen; *uncapped* deja absorber picos (pico + 30% ≈ 15 cores) |
| RAM | Pico de **129 GB** usados en el nodo; Instana aparta **~247 GB** en *requests* | **256 GB** | Si el nodo no tiene libre lo que piden los *requests*, OpenShift no arranca los pods, aunque el consumo real sea menor |
| Disco | ~6,000 IOPS (Tier 3), fsync p99 de 1.6 ms | **1.5-2 TB**, al menos **3,000 IOPS** | Ver [Pruebas de rendimiento](#pruebas-de-rendimiento) |

> ⚠️ **Esto es una PoC con carga ligera:** un solo host monitoreado (el propio OpenShift, ~170 contenedores). Cada host, aplicación, traza o log que agregues sube el consumo. Para un cliente, mide con su carga antes de pasar a producción.
>
> 💡 **¿Se puede con menos RAM?** Probablemente sí, bajando los *requests* de memoria en los `custom-values.yaml`. Todavía no está probado en esta guía.

### 2.2 Almacenamiento

- Se necesita una **StorageClass predeterminada** (el script de IBM lo valida). Aquí usamos **LVM Storage (LVMS)** sobre un LUN dedicado.
- **En SNO, `ReadWriteOnce` es suficiente**, incluso para los *raw spans*, que en multinodo piden RWX: todos los pods están en el mismo nodo y pueden montar el mismo volumen.
- **El rendimiento en PowerVS depende del tier y del tamaño**:

| Tier PowerVS | IOPS | 100 GB | 2 TB |
|---|---|---|---|
| Tier 0 | 25 IOPS/GB | 2,500 | 50,000 |
| Tier 1 | 10 IOPS/GB | 1,000 | 20,000 |
| **Tier 3** | **3 IOPS/GB** | **300** | **~6,000** |
| Fixed IOPS | 5,000 fijos (máx. 200 GB) | 5,000 | n/a |

> 💡 **En PowerVS, un disco más grande también es más rápido.** Un disco de 100 GB en Tier 3 es lentísimo; uno de 2 TB en Tier 3 ya cumple el perfil demo y el de producción. El tier se puede cambiar **en caliente** desde el portal.

**Reparto usado en esta guía (alineado al perfil demo, ~1.25 TB de 1.8 TB útiles):**

| Datastore | Réplicas | Disco |
|---|---|---|
| Elasticsearch | 1 | 100 GB |
| Kafka | 1 broker + 1 controller | 30 + 10 GB |
| Postgres | 1 | 20 GB |
| Cassandra | 1 | 150 GB |
| BeeInstana | 1 mirror | 150 GB |
| ClickHouse | 1 + Keeper 1 | 400 + 50 + 50 GB + 10 + 10 GB |
| Raw spans | n/a | 250 GB |
| EUM source maps | n/a | 10 GB |

> ⚠️ Los valores por defecto del repo de IBM están pensados para multinodo con 3 réplicas: suman **~7.5 TB**. No los uses tal cual en un SNO.

### 2.3 Red

#### Nombres DNS

Instana necesita un nombre por cada punto de entrada. Si no hay DNS real, se usan el dnsmasq del nodo (instalado solo en SNO, ver Parte 1) y el `/etc/hosts` de tu laptop:

| Nombre | Para qué |
|---|---|
| `instana.<dominio>` | UI (entrada principal) |
| `<unit>-<tenant>.instana.<dominio>` | UI de tu tenant (por ejemplo, `unit0-power.instana…`) |
| `agent.instana.<dominio>` | Conexión de agentes |
| `otlp-grpc.instana.<dominio>` | OpenTelemetry gRPC (opcional) |
| `otlp-http.instana.<dominio>` | OpenTelemetry HTTP (opcional) |

> 💡 Usar un subdominio de `*.apps.<cluster>.<dominio>` (como `instana.apps.sno.power.lab`) hace que el comodín `*.apps` del router de OpenShift ya lo cubra dentro del cluster.

#### Puertos de entrada (hacia el cluster)

| Puerto | Para qué |
|---|---|
| 443 | UI de Instana, agentes y OTLP (todo pasa por *Routes* de OpenShift) |
| 6443 | API de OpenShift (`oc`) |
| 22 | SSH al nodo (operación) |

#### Salida a internet (desde el nodo)

| Destino | Para qué |
|---|---|
| `quay.io`, `registry.redhat.io`, `mirror.openshift.com` | OpenShift y operadores de Red Hat |
| `artifact-public.instana.io` | Imágenes del backend y de los datastores, y el repositorio Helm de Instana |
| `icr.io` | Imagen del colector OpenTelemetry de Instana (IDOT) |
| Registro de agentes de Instana | Imágenes del agente (verifica el registro según el método de instalación) |

En ambientes **air-gapped** hay que espejear todo lo anterior en un registro interno.

#### ⚠️ MTU en PowerVS

El tráfico hacia servicios de IBM Cloud **en la misma región** (como `artifact-public.instana.io`) puede viajar por una ruta interna que **descarta paquetes grandes sin avisar** ("agujero negro de MTU"). El síntoma es `ImagePullBackOff` con `TLS handshake timeout`, mientras quay.io funciona. Se corrige en el [Paso 2](#paso-2--ajuste-de-red-mtu-en-powervs).

#### ⚠️ DNS en PowerVS

El NAT de PowerVS **reescribe las respuestas DNS** que contienen la IP privada (*DNS doctoring*). Por eso servicios como nip.io no sirven ahí: usa un dominio inventado o un DNS propio (ver Parte 1).

### 2.4 Seguridad

| Tema | Recomendación |
|---|---|
| **Llaves de Instana** (*sales*, *download*, *agent*) | Solo en `config.env` con `chmod 600`. Nunca en Git, chats, capturas ni notas. Para probarlas en `curl`, usa `read -s` |
| **Contraseña del admin de Instana** | Se escribe al correr `crear-custom-values.sh` (no queda en el historial). `unit/custom-values.yaml` queda con `chmod 600` y está en `.gitignore` |
| **`kubeadmin`** | Es temporal: crea tu propio usuario (htpasswd) y bórralo (ver Parte 1) |
| **Puertos públicos** | Si 443 y 6443 están abiertos a internet, restríngelos por IP de origen o usa un túnel SSH |
| **Certificados** | La guía usa los autofirmados que genera el instalador. En producción, configura los tuyos en el *core* (`cert.crt` / `cert.key`) |
| **TLS de agentes y colectores** | Con certificados autofirmados hay que usar `insecure_skip_verify` (el chart de OTel ya lo trae). Solo para laboratorio |
| **Permisos de OpenShift (SCC)** | El script crea un SCC para Cassandra (`cassandra-scc`). Los agentes y colectores corren como DaemonSets **privilegiados**: confírmalo con el equipo de seguridad del cliente |
| **Tu laptop** | Verifica **siempre** a qué cluster le estás hablando: `oc whoami --show-server` |

### 2.5 PoC vs. producción

| | PoC / demo (esta guía) | Producción |
|---|---|---|
| Tamaño | Perfil *demo* | Mínimo *production Small*, y crece según hosts, tecnologías, carga de trazas, logs, EUM y picos |
| OpenShift | SNO | **Multinodo** (3 masters + workers), dedicado a Instana |
| Réplicas de datastores | 1 | 3 (los valores por defecto del repo) |
| Discos | 1 LUN para todo | **Data, metrics, analytics y objects en almacenamiento dedicado**: sin compartir disco, VG, **pool de SAN**, RAID ni controladora. Validarlo con el equipo de storage |
| Tier PowerVS | Tier 3 aceptable | Tier 1 o Tier 0 según la carga |
| Cargas de aplicación | No en el mismo cluster | **Nunca** en el mismo cluster que el backend de Instana |
| Certificados | Autofirmados | Propios |

### 2.6 Software en tu laptop

| Herramienta | Versión | Notas |
|---|---|---|
| `oc` | La de tu OpenShift | `brew install openshift-cli` |
| `kubectl` | Cualquiera reciente | El script de IBM lo usa. `brew install kubectl` |
| **Helm** | **3.x** ⚠️ | **No uses Helm 4**: el chart de Cassandra falla con *server-side apply*. `brew install helm@3` |
| `yq` | 4.x | `brew install yq` |
| `bash` | 5.x | macOS trae bash 3.2. `brew install bash` |
| `git` | n/a | Para clonar el repo de IBM |

```bash
helm version --short     # si dice v4.x, usa helm@3 (ver Paso 3)
yq --version
/opt/homebrew/bin/bash --version | head -1     # en Mac Intel: /usr/local/bin/bash
```

### 2.7 Licencias

| Llave | Para qué |
|---|---|
| **Sales key** | Valida tu derecho a usar Instana self-hosted |
| **Download key** | Descarga imágenes y charts desde `artifact-public.instana.io` |
| **Agent key** | Autentica agentes y colectores contra tu Instana |

> ⚠️ Las llaves tienen **vigencia** (las de laboratorio suelen ser anuales). Revisa la fecha de expiración antes de comprometer una demo.

### 2.8 Checklist de pre-instalación

**Preguntas para el dueño del ambiente:**
- [ ] ¿OpenShift dedicado para Instana? ¿Versión? ¿SNO o multinodo?
- [ ] ¿StorageClass disponible? ¿De qué tipo, tier o rendimiento? ¿Discos dedicados por tipo de dato (producción)?
- [ ] ¿Salida a internet o *air-gapped*? ¿Hay proxy?
- [ ] ¿DNS donde podamos crear los nombres de Instana? ¿O usamos `/etc/hosts`?
- [ ] ¿Qué puertos se pueden abrir hacia el cluster? ¿Desde dónde se conectarán los agentes?
- [ ] ¿Certificados propios o autofirmados?
- [ ] ¿Política de seguridad para DaemonSets privilegiados (agentes)?
- [ ] ¿Las llaves de Instana están vigentes?

**Comandos de verificación (desde tu laptop):**
```bash
oc whoami --show-server
oc get nodes
oc get clusterversion
oc get sc                                   # debe haber una (default)
oc adm top node
oc debug node/<nodo> -- chroot /host bash -c 'curl -sS -o /dev/null --max-time 20 -w "Instana registry: HTTP %{http_code}\n" https://artifact-public.instana.io/v2/'
```
El último debe responder `HTTP 401`. Si da *timeout*, revisa el [Paso 2](#paso-2--ajuste-de-red-mtu-en-powervs).

---

## Paso 1 – Almacenamiento con LVM Storage (LVMS)

### 1.1 Revisar el disco y el catálogo
```bash
oc debug node/sno -- chroot /host bash -c 'cat /proc/cmdline; echo; ls /dev/mapper; echo; lsblk -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINTS /dev/mapper/*<FINAL_DEL_WWID>'
oc get packagemanifests -n openshift-marketplace lvms-operator -o jsonpath='{.status.defaultChannel}{"\n"}'
```
- `/proc/cmdline` con `rd.multipath=default` indica que el nodo usa multipath (el Agent Installer lo configura solo).
- El disco debe salir **sin `FSTYPE` ni montajes**. LVMS solo acepta discos vacíos.
- El canal debe ser `stable-4.20` (o el de tu versión de OpenShift).

### 1.2 Instalar el operador (consola web)
1. **Ecosistema → Catálogo de software** → buscar **"LVM Storage"** → **Instalar**.
2. **Canal:** `stable-4.20`. **Espacio de nombres:** el **recomendado por el operador**, `openshift-lvm-storage`. **Supervisión:** activada. **Aprobación:** Automática (en producción, Manual).
3. Esperar a que diga "Listo para usar".

![búsqueda de "LVM Storage" en el catálogo](img/01-catalogo-lvms.png)

![formulario con canal, namespace recomendado y aprobación](img/02-instalar-lvms.png)

![operador instalado y "Crear LVMCluster"](img/03-lvms-instalado.png)

> ⚠️ **No asumas el namespace.** En versiones anteriores era `openshift-storage`; en 4.20 el recomendado es `openshift-lvm-storage`. Usa siempre el que proponga el operador.

### 1.3 Crear el LVMCluster
En el operador → pestaña **LVMCluster** → **Crear LVMCluster** → **Vista YAML** → pegar `manifests/lvmcluster.yaml` con tu WWID.

![YAML del LVMCluster](img/04-lvmcluster-yaml.png)

Se le da la **ruta multipath explícita** (`/dev/mapper/<WWID>`). Si se deja que LVMS busque discos solo, podría ver cada camino (`sdc`, `sdf`, `sdi`…) como un disco distinto.

### 1.4 Verificar
```bash
oc get lvmcluster -n openshift-lvm-storage        # STATUS: Ready
oc get pods -n openshift-lvm-storage              # lvms-operator y vg-manager en Running
oc get sc                                         # lvms-vg1 (default)
```
![LVMCluster en estado Ready](img/05-lvmcluster-ready.png)

**Prueba de escritura:** crea un PVC y un pod que escriba en él. Con `oc logs` debe verse el texto y un `df` del volumen montado desde `/dev/mapper/vg1-…`. Después borra el proyecto y **regresa a `default`**:
```bash
oc delete project prueba-lvms && oc project default
```

**Descripción del namespace (opcional, para que se vea bonito):**
```bash
oc annotate namespace openshift-lvm-storage \
  openshift.io/display-name="LVM Storage · Almacenamiento local" \
  openshift.io/description="LVMS sobre el disco SAN multipath dedicado a Instana en IBM Power10." --overwrite
```

---

## Paso 2 – Ajuste de red (MTU) en PowerVS

**Haz esta prueba antes de instalar nada de Instana:**
```bash
oc debug node/sno -- chroot /host bash -c '
curl -sS -o /dev/null --max-time 20 -w "Instana: HTTP %{http_code} | TLS %{time_appconnect}s\n" https://artifact-public.instana.io/v2/
curl -sS -o /dev/null --max-time 20 -w "quay.io: HTTP %{http_code} | TLS %{time_appconnect}s\n" https://quay.io/v2/'
```
Si quay.io responde y el registro de Instana da *timeout* con `TLS 0.000000s`, tienes el agujero negro de MTU. Para confirmarlo, prueba con una ruta temporal de MTU reducido hacia la IP del registro. Si con MTU 1400 responde `HTTP 401`, está confirmado:
```bash
oc debug node/sno -- chroot /host bash -c '
IP=$(getent hosts artifact-public.instana.io | awk "{print \$1}")
R=$(ip route get $IP | head -1)
GW=$(echo $R | awk "{for(i=1;i<=NF;i++) if(\$i==\"via\") print \$(i+1)}")
DEV=$(echo $R | awk "{for(i=1;i<=NF;i++) if(\$i==\"dev\") print \$(i+1)}")
ip route add $IP/32 via $GW dev $DEV mtu lock 1400
curl -sS -o /dev/null --max-time 20 -w "Con MTU 1400: HTTP %{http_code}\n" https://artifact-public.instana.io/v2/
ip route del $IP/32'
```

**Corrección permanente:** una MachineConfig que ajusta el MSS de las conexiones que salen por `br-ex` a **1360** (MTU efectiva de 1400):
```bash
oc apply -f manifests/99-master-mss-clamp.yaml
```
> ⚠️ **El nodo se reinicia una vez** (10-15 minutos sin cluster en SNO).

Verificación:
```bash
oc get mcp master        # UPDATED=True, UPDATING=False
oc debug node/sno -- chroot /host bash -c 'systemctl is-active mss-clamp; nft list table inet mss_clamp | grep maxseg; curl -sS -o /dev/null --max-time 20 -w "Instana: HTTP %{http_code}\n" https://artifact-public.instana.io/v2/'
```
Esperado: `active`, la regla `maxseg size set 1360` y `HTTP 401`.

> 💡 Es general (todo el tráfico de salida) a propósito: la IP del balanceador del registro puede cambiar y otros servicios de IBM Cloud pueden tener el mismo problema. Bajar el MSS de 1460 a 1360 casi no afecta el rendimiento.

---

## Paso 3 – Preparar el repositorio de IBM

```bash
mkdir -p ~/instana-power && cd ~/instana-power
git clone https://github.com/instana/self-hosted-custom-edition-setup.git
cd self-hosted-custom-edition-setup/deploy

cp config.env.template config.env
chmod 600 config.env
open -e config.env
```
Llena `config.env`:
```bash
SALES_KEY=<sales key>
DOWNLOAD_KEY=<download key>
AGENT_KEY=<agent key>
CLUSTER_TYPE=ocp          # ⚠️ revisa que diga "ocp" (un "cop" truena la validación)
INSTANA_UNIT_NAME=unit0
INSTANA_TENANT_NAME=power
```

**Helm 3 junto al Helm 4 (si `brew` te instaló el 4):**
```bash
brew install helm@3
/opt/homebrew/opt/helm@3/bin/helm version --short
```
A partir de aquí, **todos** los comandos del script se corren con este prefijo:
```bash
PATH="/opt/homebrew/opt/helm@3/bin:$PATH" /opt/homebrew/bin/bash ./shce.sh ...
```

**`KUBECONFIG` en cada terminal nueva:**
```bash
export KUBECONFIG=~/ocp-power/auth/kubeconfig
oc whoami --show-server       # debe ser TU cluster
```
> 💡 Atajo: `echo 'alias ocpower="export KUBECONFIG=~/ocp-power/auth/kubeconfig && oc whoami --show-server"' >> ~/.zshrc`

---

## Paso 4 – Verificar las imágenes contra el registro

```bash
cp ~/Downloads/verificar-imagenes.sh .
/opt/homebrew/bin/bash ./verificar-imagenes.sh
```
![verificación de imágenes, todas en ✅](img/06-verificar-imagenes.png)

> 📝 **Nota sobre esta captura:** se tomó al final, ya con Instana instalado, y en ese momento varias consultas al registro regresaron ⚠️. No es un problema de las imágenes: todas están corriendo en el cluster, así que sí existen y son ppc64le. **En una instalación normal, antes de empezar, todas deben salir en ✅.** Si a ti te sale ⚠️, revisa tu `DOWNLOAD_KEY` y tu conexión al registro antes de seguir.

Todas deben salir con ✅. **Lo que se encontró en diciembre de 2026** al comparar los tags por defecto del repo con los de `POWER.md`:

| Imagen | Default del repo | Resultado | Usado en esta guía |
|---|---|---|---|
| Elasticsearch | `8.19.8_v0.29.0` | ⚠️ **no existe** | `8.19.13_v0.40.0` (POWER.md) |
| BeeInstana aggregator e ingestor | `v1.85.108-release` | ⚠️ **no existe** | `v1.164.3-release` (POWER.md) |
| Cassandra | `4.1.8_v0.35.0` | ✅ existe, ❌ **truena en Power** | `4.1.8_v0.32.0` (POWER.md) |
| ClickHouse | `clickhouse:25.8.13.73-5` | ✅ existe (no probada) | `clickhouse-openssl:25.8.13.1-1-lts-ibm` (POWER.md) |
| Resto | defaults del repo | ✅ funcionan | defaults del repo |

> ⚠️ **Que una imagen tenga manifiesto ppc64le no garantiza que funcione en Power.** Prioriza los tags de `POWER.md` en los componentes con código nativo (Cassandra, ClickHouse).

---

## Paso 5 – Generar los `custom-values.yaml`

```bash
cp ~/Downloads/crear-custom-values.sh .
open -e crear-custom-values.sh        # ajusta SC y BASE_DOMAIN si es necesario
/opt/homebrew/bin/bash ./crear-custom-values.sh
```
Pide la contraseña del admin de Instana (no se ve en pantalla). Genera los 8 archivos con:
- Réplicas en 1 y tamaños del perfil demo.
- Las imágenes corregidas para Power.
- Replicación de Kafka en 1.
- `storageConfigs` para `rawSpans` **y** `eumSourceMaps`.
- Hosts de ClickHouse a una sola réplica en el *core*.
- Acceptors de agente y OTLP en el puerto 443.

Cada valor que cambia respecto al default trae un comentario con el porqué.

> 💡 En zsh, `#` **no es comentario** si lo pegas en la línea de comandos. Los comentarios solo funcionan dentro de archivos.

---

## Paso 6 – Instalar los datastores, uno a la vez

Instalarlos **por separado** permite verificar cada uno y saber exactamente cuál falla.

Para no repetir el prefijo de Helm 3 en cada comando, define esta función en tu terminal:
```bash
shce() { PATH="/opt/homebrew/opt/helm@3/bin:$PATH" /opt/homebrew/bin/bash ./shce.sh "$@"; }
shce datastores apply postgres
```

| # | Comando (`./shce.sh datastores apply …`) | Verificación | Esperado | Tiempo |
|---|---|---|---|---|
| 1 | `postgres` | `oc get cluster -n instana-postgres` | `Cluster in healthy state` | ~2 min |
| 2 | `elasticsearch` | `oc get elasticsearch -n instana-elastic` | `HEALTH: green`, `NODES: 1` | ~3 min |
| 3 | `kafka` | `oc get kafka -n instana-kafka` | `READY: True`, sin warnings | ~3 min |
| 4 | `cassandra` (instala antes cert-manager) | `oc get cassandradatacenter cassandra -n instana-cassandra -o jsonpath='{.status.cassandraOperatorProgress}'` | `Ready` | 5-10 min |
| 5 | `clickhouse` | `oc get clickhouseinstallation,clickhousekeeperinstallation -n instana-clickhouse` | `Completed` | ~3 min |
| 6 | `beeinstana` | `oc get pods,pvc -n instana-beeinstana` | aggregator, operator, config e ingestor en `Running` | ~5 min |

En cada uno revisa también los pods y PVCs:
```bash
oc get pods,pvc -n <namespace>
```
> 💡 **`Bound` es el estado final y correcto de un PVC**, no un estado de espera. Lo que se espera es que el **pod** esté `Running` y listo (`1/1`, `2/2`…).

![Postgres en estado healthy](img/07-postgres.png)

![Elasticsearch green](img/08-elasticsearch.png)

![Kafka READY](img/09-kafka.png)

![Cassandra Ready](img/10-cassandra.png)

![ClickHouse Completed](img/11-clickhouse.png)

![pods de BeeInstana en Running](img/12-beeinstana.png)

**Si un pod entra en `CrashLoopBackOff`:**
```bash
oc get pod <pod> -n <ns> -o jsonpath='{range .status.containerStatuses[*]}{.name}{" -> "}{.lastState.terminated.reason}{" | código: "}{.lastState.terminated.exitCode}{"\n"}{end}'
oc logs <pod> -n <ns> -c <contenedor> --previous --tail=60
oc get events -n <ns> --sort-by=.lastTimestamp | tail -15
```

---

## Paso 7 – Instalar el backend de Instana

```bash
shce backend apply
```
Instala el **operador**, el **core** (unos 30-40 pods, con migraciones de base de datos), la **unit/tenant** y las **Routes**. Tarda **20-40 minutos**.

En otra terminal:
```bash
oc get core -n instana-core                       # DB MIGRATION STATUS / COMPONENTS STATUS
oc get pods -n instana-core | grep -v Running     # se va vaciando
```

Al final:
```
* Successfully installed Instana Self-Hosted Custom Edition on ocp!
*  URL: https://instana.apps.sno.power.lab
```
```bash
oc get core -n instana-core
oc get unit -n instana-units
oc get routes -n instana-core      # ui-client-ssl, ui-client-tenant, acceptor
```
![estado final del backend (Core, Unit y rutas)](img/13-instalacion-exitosa.png)

> 💡 Si el script se rinde por tiempo (*Timed out … componentsStatus*), no significa que falló: busca qué pod no está `Running`, corrige y vuelve a correr `backend apply`. Es seguro repetirlo.

---

## Paso 8 – Entrar a la UI

En tu laptop, agrega a `/etc/hosts` (con la **IP con la que llegas al cluster**, en PowerVS normalmente la pública):
```
<IP_PUBLICA>  instana.apps.sno.power.lab unit0-power.instana.apps.sno.power.lab agent.instana.apps.sno.power.lab otlp-grpc.instana.apps.sno.power.lab otlp-http.instana.apps.sno.power.lab
```
Abre **https://unit0-power.instana.apps.sno.power.lab**, acepta el certificado autofirmado y entra con `admin@instana.local` y tu contraseña.

![pantalla de login de Instana](img/14-login-instana.png)

> 📸 **Captura:** `img/15-tenant-ready.png`: "Your tenant unit is ready"

---

## Paso 9 – OTLP y colectores en otros clusters

El script de IBM **solo crea las Routes de la UI y del agente**. Para OpenTelemetry hacen falta tres cosas:

**1. Acceptors en el core** (ya incluidos por `crear-custom-values.sh`) y volver a aplicar:
```bash
shce backend apply
```

**2. Routes:**
```bash
oc create route passthrough otlp-grpc --hostname=otlp-grpc.instana.apps.sno.power.lab --service=gateway-v2 --port=https -n instana-core
oc create route passthrough otlp-http --hostname=otlp-http.instana.apps.sno.power.lab --service=gateway-v2 --port=https -n instana-core
```

**3. Nombres en el DNS o `/etc/hosts`** (ver Paso 8).

**Prueba desde tu laptop:**
```bash
curl -sk -o /dev/null -w "HTTP %{http_code}\n" -X POST https://otlp-http.instana.apps.sno.power.lab/v1/metrics
# 403 = llegó, pero sin llave ✅

read -s -p "Agent key: " AK; echo
curl -sk -o /dev/null -w "HTTP %{http_code}\n" -X POST -H "x-instana-key: $AK" -H "Content-Type: application/json" -d '{}' https://otlp-http.instana.apps.sno.power.lab/v1/metrics
unset AK
# 200 = aceptado ✅
```

| Código | Significado |
|---|---|
| `000` | No conecta (nombre no resuelve, puerto cerrado o Route inexistente) |
| `403` | Llegó al gateway, pero sin llave o con llave incorrecta |
| `200` | Todo bien |

**Colector OpenTelemetry de Instana en otro cluster** (sin DNS para `power.lab`), usando `hostAliases`:
```bash
helm install instana-otel-collector \
  --repo https://instana.github.io/instana-otel-collector instana-otel-collector-chart \
  --namespace instana-otel-collector --create-namespace \
  --set clusterName=<NOMBRE_DEL_CLUSTER> \
  --set instanaEndpoint=otlp-grpc.instana.apps.sno.power.lab:443 \
  --set instanaKey=<AGENT_KEY> \
  --set 'daemonset.hostAliases[0].ip=<IP_PUBLICA>' \
  --set 'daemonset.hostAliases[0].hostnames[0]=otlp-grpc.instana.apps.sno.power.lab' \
  --set 'statefulset.hostAliases[0].ip=<IP_PUBLICA>' \
  --set 'statefulset.hostAliases[0].hostnames[0]=otlp-grpc.instana.apps.sno.power.lab'
```
> 💡 Las comillas simples en cada `--set` son necesarias en zsh por los corchetes `[0]`. El chart ya trae `insecure_skip_verify: true` para el certificado autofirmado.

---

## Pruebas de rendimiento

### Disco (`fio`)

La prueba tarda unos 8 minutos. Los primeros 2 a 3 son la instalación de `fio` dentro del pod, así que es normal no ver resultados al principio. Corre en el mismo disco que Instana: evita hacerla en medio de una demo.

```bash
oc new-project prueba-fio
oc adm policy add-scc-to-user anyuid -z default -n prueba-fio
oc apply -f manifests/fio-prueba-disco.yaml -n prueba-fio
oc logs -f fio -n prueba-fio
```

Espera a que aparezca `### FIN` y limpia:

```bash
oc delete project prueba-fio
oc project default
```

**Resultados medidos** (volumen PowerVS Tier 3 de ~2 TB, LVMS, con Instana corriendo al mismo tiempo, diciembre 2026; salida completa en [`resultados/fio-2026-12-21.txt`](resultados/fio-2026-12-21.txt)):

| Prueba | Requisito demo | Requisito prod Small | Medido | ¿Cumple? |
|---|---|---|---|---|
| IOPS lectura aleatoria 4K | 1,000 | 3,000 | **5,996** | ✅ demo y prod |
| IOPS escritura aleatoria 4K | 1,000 | 3,000 | **5,970** | ✅ demo y prod |
| IOPS mixta 70/30 4K | — | — | **6,030** (4,220 + 1,810) | — |
| Escritura secuencial (archivo de 8 GB, 1M) | 125 MB/s | 250 MB/s | **693 MB/s** | ✅ demo y prod |
| fsync p99 (regla de etcd) | < 10 ms | < 10 ms | **1.6 ms** (p99.9 = 3.7 ms) | ✅ sobrado |

> 🔍 **Lo que dicen los números:**
> - **El tope del Tier 3 es real y exacto.** 3 IOPS/GB × ~2,000 GB = ~6,000 IOPS, y todas las pruebas aleatorias chocan justo ahí. PowerVS limita por **número de operaciones**, no por megas.
> - **Ese tope es compartido.** Las ~6,000 IOPS son para todos los datastores juntos (Cassandra, ClickHouse, Kafka, Elasticsearch, Postgres). Para demo hay 6 veces el requisito; para producción Small solo 2 veces, y además producción pide discos separados por tipo de dato.
> - **Las pruebas secuenciales de 60 s dieron 6,243 MB/s de lectura y 4,126 MB/s de escritura.** No son creíbles como rendimiento sostenido: el archivo es chico (8 GB) y el cache del arreglo de almacenamiento lo está sirviendo. Fíjate que también se quedan en ~6,000 operaciones por segundo. Para la tabla se usa la escritura inicial de 8 GB (693 MB/s), que es la más honesta.
> - **La latencia de fsync es excelente.** Kafka, etcd y Postgres no van a ser el cuello de botella.
> - **Si se necesitan más IOPS**, se puede cambiar el volumen a Tier 1 (10 IOPS/GB, ~20,000 IOPS) en caliente desde el portal de PowerVS, o repartir los datos en varios volúmenes.

### Consumo real con Instana corriendo

Se midió dos veces: **en reposo** (Instana sin nada que monitorear) y **con el agente de Instana instalado en el mismo OpenShift**, después de más de 24 horas. Salida completa en [`resultados/consumo-2026-12-23.txt`](resultados/consumo-2026-12-23.txt).

**Tres fuentes, porque cada una mide algo distinto:**

1. **Prometheus de OpenShift** (consola → *Observe → Metrics*): pico y promedio de 24 h, en CPUs de Kubernetes (hilos).
   ```
   max_over_time(sum(rate(container_cpu_usage_seconds_total{namespace=~"instana-.*",container!=""}[5m]))[24h:5m])
   avg_over_time(sum(rate(container_cpu_usage_seconds_total{namespace=~"instana-.*",container!=""}[5m]))[24h:5m])
   max_over_time(sum(container_memory_working_set_bytes{namespace=~"instana-.*",container!=""})[24h:5m]) / 1024^3
   max_over_time(sum(rate(node_cpu_seconds_total{mode!="idle"}[5m]))[24h:5m])
   max_over_time((node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes)[24h:5m]) / 1024^3
   ```
2. **`lparstat`**: cores **físicos** de POWER10 que consume la LPAR (columna `physc`). Es el dato que importa en Power. Son 30 muestras de 1 minuto:
   ```bash
   oc debug node/sno -- chroot /host lparstat 60 30
   ```
3. **Requests**, lo que los pods apartan aunque no lo usen:
   ```bash
   oc describe node sno | grep -A8 "Allocated resources"
   ```

| Métrica | Doc (demo, x86) | En reposo | Con agente (24 h) |
|---|---|---|---|
| CPU de Instana (hilos de Kubernetes) | 16 cores | — | promedio **9.9**, pico **11.78** |
| CPU del nodo completo (hilos) | — | 5.2 (instantáneo) | pico **33.92** |
| **Cores físicos POWER10 (`physc`)** | — | 6.0-7.4 | promedio **9.5**, pico **11.3** (58 muestras) |
| Memoria de Instana | 64 GB | — | pico **93.45 GB** |
| Memoria del nodo completo | — | ~94 GB | pico **128.9 GB** |
| CPU apartada (*requests*) | — | 74 hilos (~9.25 cores físicos) | igual |
| Memoria apartada (*requests*) | — | **~247 GB** | igual |

> 🔍 **Lo que dicen los números:**
> - **Instana trabaja parejo.** El pico de CPU es solo ~19% más que el promedio, sin picos violentos.
> - **OpenShift pesa.** El nodo completo usa casi 3 veces la CPU de Instana y ~35 GB más de RAM (etcd, API, red OVN, monitoreo, el propio agente). En Standard Edition sobre k3s esto pesa mucho menos.
> - **En Power se dimensiona por `physc`, no por hilos.** En esta carga, el pico del nodo fue de 33.9 hilos contra 11.3 cores físicos, unos 3 hilos por core. Con SMT8 y procesador compartido, un core cuenta como ocupado aunque solo trabaje una parte de sus 8 hilos.
> - **La RAM la deciden los *requests*.** El consumo real (129 GB) cabría en menos, pero los ~247 GB apartados obligan a una LPAR de 256 GB con los valores actuales.

### Cómo leer los números de `fio`
- **IOPS:** cuántas operaciones individuales por segundo (🚗 cuántos coches pasan). Importa para las bases de datos.
- **BW (MB/s):** cuánto volumen de datos se mueve (🚚 cuánta carga total). Importa para ClickHouse y Kafka.
- **Latencia:** cuánto tarda cada operación (⏱️). Mira el **p99**, los peores casos: son los que causan dashboards lentos.
- **fsync:** obliga a que cada escritura quede físicamente en disco. Es lo que sufren etcd, Kafka y Postgres.

---

## Troubleshooting

| Síntoma | Causa | Solución |
|---|---|---|
| `Invalid CLUSTER_TYPE: cop` | Error de dedo en `config.env` | `sed -i '' 's/^CLUSTER_TYPE=.*/CLUSTER_TYPE=ocp/' config.env` |
| `zsh: command not found: kubectl` | `kubectl` no instalado | `brew install kubectl` |
| `ImagePullBackOff` + `TLS handshake timeout` hacia `artifact-public.instana.io` | Agujero negro de MTU en PowerVS | [Paso 2](#paso-2--ajuste-de-red-mtu-en-powervs) |
| `Progress deadline exceeded` en un operador | El pod no llegó a `Ready` (normalmente por la imagen) | `oc get events` → ver la causa real |
| `ImagePullBackOff` con *manifest unknown* | Tag del repo inexistente | [Paso 4](#paso-4--verificar-las-imágenes-contra-el-registro) |
| `server-side apply failed … priorityClassName … "null"` (Cassandra) | **Helm 4** | Usar Helm 3; borrar el release fallido: `helm uninstall cassandra -n instana-cassandra` |
| Cassandra `CrashLoopBackOff`, código 3, `Missing Epoll netty libraries` | Tag `4.1.8_v0.35.0` no funciona en ppc64le | `image.tag: 4.1.8_v0.32.0`, reaplicar y `oc delete pod instana-cassandra-default-sts-0 -n instana-cassandra` |
| `js-stack-trace-translator` en `CrashLoopBackOff` con `S3ExternalStorageClient` en el log | Falta `storageConfigs.eumSourceMaps` en el core | Agregarlo y volver a correr `backend apply` |
| `Timed out … componentsStatus` | Un componente del core no está listo | `oc get pods -n instana-core \| grep -v Running` |
| `oc debug`: `namespaces "prueba-…" not found` | `oc new-project` te dejó en un proyecto que ya borraste | `oc project default` |
| `oc` habla con otro cluster (`no such host …techzone…`) | Terminal nueva sin `KUBECONFIG` | `export KUBECONFIG=…` y `oc whoami --show-server` |
| `Error from server (NotFound): "#"` | Comentario `#` pegado en zsh | No pegar comentarios en la línea de comandos |
| `curl … HTTP 000` hacia Instana | El nombre no está en `/etc/hosts` o no existe la Route | `grep instana /etc/hosts`, `oc get routes -n instana-core` |
| UI: usuario o contraseña inválidos (`kubeadmin`) | Espacio o carácter extra al copiar | `pbcopy < auth/kubeadmin-password` |

### Mensajes que parecen error pero no lo son
- `curl: Failed to connect … 8090` en los primeros segundos de un servicio: todavía está arrancando.
- `Back-off restarting failed container` mientras corriges algo: Kubernetes reintentando.
- `WARNING: … PodSecurity …` al crear pods de prueba: aviso de política, no bloquea.

---

## Notas de aprendizaje

> 📝 **Canales de un operador** (`stable-4.20`, `candidate`, `fast`…): son "carriles" de actualización. `stable-X.Y` = versión soportada en producción y compatible con tu OpenShift.

> 📝 **Nivel de capacidad de un operador** (1 a 5): Instalación básica → Mejoras sin inconvenientes → Ciclo de vida completo → Conocimientos profundos → Piloto automático. LVMS está en el nivel 2: los respaldos son responsabilidad tuya.

> 📝 **Operador vs. recurso personalizado (CR):** el operador es el *cómo* (la automatización) y el CR es el *qué* (lo que quieres). Instalar el operador no hace nada hasta que creas su CR (por ejemplo, el LVMCluster).

> 📝 **El namespace del operador** es donde vive el operador, no lo que administra. Las aplicaciones piden almacenamiento desde **sus propios** namespaces a través de la **StorageClass**, que es global.

> 📝 **Columnas de una StorageClass:** `(default)` = la usa quien no especifica otra · `Delete` = borrar el PVC borra los datos · `WaitForFirstConsumer` = el volumen se crea hasta que un pod lo usa · `ALLOWVOLUMEEXPANSION` = se puede agrandar sin recrear.

> 📝 **Helm vs. operador vs. GitOps:** Helm empaqueta e instala un componente; el operador lo mantiene vivo; Argo CD / GitOps orquesta muchos componentes en orden desde Git.

> 📝 **Aprobación de actualizaciones:** Automática para laboratorio; **Manual** con clientes en producción, para que nada se actualice sin revisión.

> 📝 **Tiers de PowerVS:** rendimiento = tier × tamaño. Pedir discos más grandes también los hace más rápidos.

> 📝 **`oc new-project` cambia tu proyecto actual.** Después de borrar un proyecto de prueba: `oc project default`.

> 📝 **`KUBECONFIG` vive solo en la terminal donde lo exportas.** Antes de cada sesión: `oc whoami --show-server`. Con varios clusters (TechZone, clientes…), pegarle al equivocado puede salir caro.

> 📝 **Confía, pero verifica:** la documentación y el repo oficial tenían tags inexistentes y tags que no funcionan en Power. Cada afirmación de esta guía se probó en el ambiente.

---

## Versiones probadas

| Componente | Versión |
|---|---|
| OpenShift | 4.20.46 (SNO, ppc64le) |
| RHCOS | 9.6 |
| LVM Storage | 4.20.3 (canal `stable-4.20`) |
| Repo `self-hosted-custom-edition-setup` | diciembre de 2026 |
| Chart operador / core / unit de Instana | 1.10.0 / 1.16.0 / 1.3.0 |
| Backend de Instana | 3.317 |
| cert-manager | v1.20.2 |
| Helm | **3.x** (no 4.x) |
| Hardware | IBM Power10 en PowerVS, Tier 3 |

---

## Siguientes pasos

- [x] Resultados de `fio`
- [x] Consumo real de Instana (tabla "doc vs. medido")
- [x] Agente de Instana en el propio OpenShift (Instana monitoreando la plataforma donde vive)
- [ ] Probar una PoC con menos RAM bajando los *requests* de memoria
- [ ] App de demo (Flutter + ACE + MQ) en **otro** cluster, monitoreada de punta a punta
- [ ] EUM móvil (requiere habilitar el acceptor `eum` con su Route, igual que OTLP)
- [ ] Usuario propio en OpenShift y eliminar `kubeadmin`
- [ ] Empaquetar como GitOps (Argo CD)

---

## Referencias

- [IBM: Instana Self-Hosted Custom Edition (Kubernetes / OpenShift)](https://www.ibm.com/docs/en/SSE1JP5/src/pages/self_hosted/kubernetes_operator/index.html)
- [IBM: Setting up data stores](https://www.ibm.com/docs/en/SSE1JP5/src/pages/self_hosted/kubernetes_operator/datastores/index.html)
- [IBM: System requirements – single-node (Standard Edition 1.0.329)](https://www.ibm.com/docs/en/instana-observability/standard/1.0.329?topic=cluster-system-requirements)
- [GitHub: instana/self-hosted-custom-edition-setup](https://github.com/instana/self-hosted-custom-edition-setup) (incluye `POWER.md`)
- [GitHub: instana/instana-otel-collector](https://github.com/instana/instana-otel-collector)
- [IBM: Power Virtual Server – storage tiers](https://www.ibm.com/docs/en/SS6QJ7/architecture-public-cloud.html)

---

*Probado en IBM Power10 (PowerVS) · OpenShift 4.20.46 SNO · LVMS 4.20.3 · Instana Self-Hosted Custom Edition · diciembre de 2026.*
