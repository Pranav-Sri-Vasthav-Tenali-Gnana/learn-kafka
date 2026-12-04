// Module 11 · Security (KDG ch.11, Kafka docs §7). Original text; books cited as further reading.
export default {
'tls-listeners': {
  min: 26, ref: 'KDG ch.11 (Securing Kafka) · Kafka docs: Security §7.2–7.3 (listeners, SSL) · KIP-103 (separate listeners), KIP-651 (PEM keys), KIP-371 (principal mapping rules) · librdkafka CONFIGURATION.md',
  learn: ['Configure listeners, advertised listeners and the security protocol map', 'Explain why advertised.listeners breaks Docker/Kubernetes setups', 'Set up TLS encryption and mutual TLS authentication', 'Map certificate DNs to principals', 'Rotate certificates and understand TLS performance costs'],
  met: ['Listener', 'Protocol', 'Principal'],
  nodes: {
    pod: { x: 140, y: 110, l: 'Pod in cluster', i: 'user', sub: 'bootstrap kafka:9092', w: 190 },
    lap: { x: 160, y: 330, l: 'Laptop / partner', i: 'globe', sub: 'bootstrap kafka.example.com:9094', w: 270 },
    b: { x: 520, y: 220, l: 'Broker kafka-0', i: 'server', sub: 'INTERNAL :9092 · EXTERNAL :9094 · CONTROLLER :9093', w: 300 },
    ctl: { x: 880, y: 90, l: 'KRaft controllers', i: 'flag', sub: 'CONTROLLER listener (SSL)', w: 230 },
    ca: { x: 880, y: 330, l: 'Certificate authority', i: 'key', sub: 'issues broker + client certs', w: 230 },
    note: { k: 'text', x: 500, y: 450, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Defaults', h: 'Out of the box, Kafka trusts everyone',
      p: ['A default broker listens on **PLAINTEXT**: no encryption, no authentication, and with no authorizer every client may read and write every topic. Fine on a laptop, unacceptable anywhere else.', 'Security has four layers covered by this module: **encryption** (TLS), **authentication** (TLS certificates or SASL), **authorisation** (ACLs) and **resource limits** (quotas). This lesson sets up the network side: listeners and TLS.'],
      c: ['key', 'Encrypt, authenticate, authorise, limit: four separate layers.'],
      show: ['pod', 'lap', 'b', 'note'], f: [['pod', 'b', 'bad', 'PLAINTEXT'], ['lap', 'b', 'bad', 'PLAINTEXT']], o: { b: { s: 'bad', sub: 'PLAINTEXT://:9092 · anyone can do anything' } }, m: ['PLAINTEXT', 'none', 'ANONYMOUS'] },
    { tag: 'CONCEPT', n: 'Listeners', h: 'Named listeners',
      p: ['A broker can expose several **named listeners**, each on its own port with its own security protocol: `listeners=INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9094,CONTROLLER://0.0.0.0:9093` and `listener.security.protocol.map=INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL`.', '`inter.broker.listener.name` picks the listener brokers use to replicate; in KRaft `controller.listener.names` picks the one for controller traffic. Protocols: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL.'],
      c: ['key', 'One port per audience: internal clients, external clients, controllers.'],
      add: ['ctl'], f: [['b', 'ctl', 'acc2', 'CONTROLLER (SSL)']], o: { b: { s: '', sub: 'INTERNAL :9092 · EXTERNAL :9094 · CONTROLLER :9093' } }, m: ['3 listeners', 'SASL_SSL / SSL', '–'] },
    { tag: 'CONCEPT', n: 'Advertised', h: 'advertised.listeners: what clients are told',
      p: ['Clients connect to a bootstrap address only once; the **metadata** response then tells them each broker’s address, taken from `advertised.listeners` **for the listener the client used**. A pod bootstrapping via INTERNAL is told `kafka-0.kafka.svc:9092`; a laptop via EXTERNAL is told `kafka-0.example.com:9094`.', 'If the advertised address is unreachable from the client (e.g. `localhost` inside Docker, or a pod DNS name for an outside client), the bootstrap succeeds and everything else times out: the most common Kafka networking bug.'],
      c: ['warn', 'Bootstrap works but produce times out ⇒ check advertised.listeners.'],
      f: [['pod', 'b', 'acc2', 'INTERNAL → kafka-0.kafka.svc:9092'], ['lap', 'b', 'acc2', 'EXTERNAL → kafka-0.example.com:9094']], o: { note: { t: 'advertised.listeners=INTERNAL://kafka-0.kafka.svc:9092,EXTERNAL://kafka-0.example.com:9094' } } },
    { tag: 'CONCEPT', n: 'TLS', h: 'TLS encryption',
      p: ['With SSL or SASL_SSL, traffic is encrypted with TLS. The broker presents a **certificate** from its **keystore**; clients verify it against their **truststore** (the CA). Hostname verification (`ssl.endpoint.identification.algorithm=https`, the default since Kafka 2.0) checks the certificate’s SAN matches the advertised host, so certificates must list every advertised name.', 'Keystores can be JKS, PKCS12 or PEM (KIP-651). Enable TLSv1.3 where clients support it.'],
      c: ['key', 'Broker cert SANs must cover every advertised hostname.'],
      add: ['ca'], f: [['ca', 'b', 'acc2', 'broker cert'], ['pod', 'b', 'good', 'TLS']], o: { b: { s: 'good', sub: 'cert SAN: kafka-0.kafka.svc, kafka-0.example.com' } }, m: ['3 listeners', 'TLS', '–'] },
    { tag: 'CONCEPT', n: 'mTLS', h: 'Mutual TLS: clients prove who they are',
      p: ['With `ssl.client.auth=required` on an SSL listener, clients must present their own certificate too. The broker derives the **principal** from the certificate’s distinguished name: by default `User:CN=orders-service,OU=apps,O=Acme`.', '`ssl.principal.mapping.rules` (KIP-371) rewrite DNs into short names with regex rules, e.g. `RULE:^CN=([A-Za-z0-9-]+),OU=apps,O=Acme$/$1/L` → `User:orders-service`. ACLs (lesson 3) are written for those principals.'],
      c: ['tip', 'mTLS = encryption + authentication in one; principals come from cert DNs.'],
      f: [['ca', 'lap', 'acc2', 'client cert'], ['lap', 'b', 'good', 'mTLS']], o: { lap: { s: 'good', sub: 'cert CN=Orders-Service,OU=apps' }, note: { t: 'CN=Orders-Service,OU=apps,O=Acme → User:orders-service' } }, m: ['3 listeners', 'mTLS', 'orders-service'] },
    { tag: 'CONCEPT', n: 'Clients', h: 'Client configuration',
      p: ['Java: `security.protocol=SSL`, `ssl.truststore.location`, and for mTLS `ssl.keystore.location` + passwords. librdkafka (Python): `security.protocol=SSL`, `ssl.ca.location`, and for mTLS `ssl.certificate.location` + `ssl.key.location`; current versions verify hostnames by default.', 'Keep keys out of images and config repos: mount them from a secret store and restrict file permissions.'],
      c: ['warn', 'Disabling hostname verification to “make it work” enables man-in-the-middle attacks.'],
      o: { note: { t: 'Python: {"security.protocol": "SSL", "ssl.ca.location": "/etc/kafka/ca.pem", "ssl.certificate.location": "…", "ssl.key.location": "…"}' } } },
    { tag: 'CASE', n: 'Rotation', h: 'Case: rotating certificates without downtime',
      p: ['Certificates expire. Broker keystores can be updated **dynamically**: write the new keystore file and run `kafka-configs.sh --alter --entity-type brokers --entity-name 0 --add-config listener.name.external.ssl.keystore.location=…`; new connections use the new cert without a restart.', 'Rotate a CA by first adding the new CA to every truststore, then reissuing certificates, then removing the old CA. Alert on expiry dates weeks ahead.'],
      c: ['tip', 'Trust the new CA everywhere before any certificate uses it.'],
      o: { ca: { s: 'warn', sub: 'old CA expires in 30 days' }, note: { t: 'Order: add new CA to truststores → reissue certs → remove old CA' } } },
    { tag: 'TRADE-OFF', n: 'Cost', h: 'Trade-off: the cost of TLS',
      p: ['Without TLS, brokers send log data to consumers with **zero-copy** (`sendfile`): bytes go from page cache to socket without entering the JVM. With TLS, data must be encrypted in user space, so zero-copy is lost and CPU use rises; modern CPUs with AES-NI and TLS 1.3 keep the overhead moderate (often tens of percent of broker CPU, workload-dependent).', 'Budget CPU headroom and benchmark; do not skip TLS for performance on untrusted networks.'],
      c: ['tip', 'TLS costs CPU and zero-copy; measure, then provision for it.'],
      table: [['Aspect', 'PLAINTEXT', 'TLS'], ['Zero-copy reads', 'Yes', 'No'], ['Broker CPU', 'Baseline', 'Higher'], ['Confidentiality', 'None', 'Yes'], ['Client identity', 'None', 'With mTLS']],
      o: { ca: { s: '', sub: 'issues broker + client certs' }, note: { t: 'Measure: broker CPU and p99 fetch latency with and without TLS' } } },
    { tag: 'CASE', n: 'Kubernetes', h: 'Case: exposing Kafka outside Kubernetes',
      p: ['Each broker needs its own externally reachable address, because clients talk directly to partition leaders. Options: a LoadBalancer **per broker**, NodePorts, or an ingress with TLS passthrough and per-broker hostnames (SNI). Operators like Strimzi generate the matching advertised listeners.', 'A single load balancer in front of all brokers works only for bootstrap; subsequent connections go to the advertised per-broker addresses.'],
      c: ['warn', 'One load balancer for all brokers is not enough: every broker must be addressable.'],
      o: { lap: { s: '', sub: 'via kafka-0/1/2.example.com' }, note: { t: 'bootstrap.example.com:9094 → metadata → kafka-0.example.com, kafka-1…, kafka-2…' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: listeners and TLS',
      table: [['Setting', 'Purpose'], ['listeners', 'Bind ports per named listener'], ['advertised.listeners', 'Addresses returned in metadata'], ['security.protocol.map', 'Listener → PLAINTEXT/SSL/SASL_*'], ['ssl.client.auth=required', 'mTLS'], ['principal mapping rules', 'DN → short principal'], ['Dynamic keystore update', 'Rotate without restart']],
      c: ['key', 'Get advertised listeners right, then encrypt every listener.'],
      o: { note: { t: 'Next: SASL authentication.' } } },
  ],
  code: { title: 'PYTHON · RESOLVE ADVERTISED LISTENERS AND MAP CERTIFICATE DNs TO PRINCIPALS', src: `
import re

BROKER = {
    "listeners": "INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9094,CONTROLLER://0.0.0.0:9093",
    "advertised.listeners": "INTERNAL://kafka-0.kafka.svc:9092,EXTERNAL://kafka-0.example.com:9094",
    "listener.security.protocol.map": "INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL",
    "inter.broker.listener.name": "INTERNAL",
    "controller.listener.names": "CONTROLLER",
}
# ssl.principal.mapping.rules=RULE:^CN=([A-Za-z0-9-]+),OU=apps,O=Acme$/$1/L,DEFAULT
MAPPING_RULES = ["RULE:^CN=([A-Za-z0-9-]+),OU=apps,O=Acme$/$1/L", "DEFAULT"]

def parse(csv):
    out = {}
    for item in csv.split(","):
        name, rest = item.split("://") if "://" in item else item.split(":", 1)
        out[name] = rest
    return out

def metadata_for(listener_used):
    """Brokers answer metadata with the advertised address of the SAME listener the client used."""
    adv = parse(BROKER["advertised.listeners"])
    proto = parse(BROKER["listener.security.protocol.map"])
    return adv.get(listener_used), proto.get(listener_used)

for client, listener in (("pod in cluster", "INTERNAL"), ("laptop on VPN", "EXTERNAL")):
    addr, proto = metadata_for(listener)
    print(f"{client:15s} bootstraps via {listener:8s} -> told to use {addr} ({proto})")

def map_principal(dn, rules=MAPPING_RULES):
    """Turn a certificate's distinguished name into a principal, first matching rule wins."""
    for rule in rules:
        if rule == "DEFAULT":
            return "User:" + dn                          # whole distinguished name
        pattern, replacement, flag = re.match(r"RULE:(.*)/(.*)/(L?)$", rule).groups()
        hit = re.match(pattern, dn)
        if hit:
            name = replacement.replace("$1", hit.group(1))
            return "User:" + (name.lower() if flag == "L" else name)
    return "User:ANONYMOUS"

for dn in ("CN=Orders-Service,OU=apps,O=Acme", "CN=alice,OU=people,O=Acme"):
    print(f"{dn:34s} -> {map_principal(dn)}")
# A real mTLS client (confluent-kafka):
# Producer({"bootstrap.servers": "kafka.example.com:9094", "security.protocol": "SSL",
#           "ssl.ca.location": "/etc/kafka/ca.pem", "ssl.certificate.location": "/etc/kafka/client.pem",
#           "ssl.key.location": "/etc/kafka/client.key"})` },
  quiz: [
    ['What do clients receive from advertised.listeners?', ['Nothing', 'The broker addresses to use after bootstrap, for the listener they connected through', 'ACLs', 'Certificates'], 1, 'Metadata.'],
    ['What does ssl.client.auth=required enable?', ['Encryption only', 'Mutual TLS: clients must present certificates', 'SASL', 'ACLs'], 1, 'mTLS.'],
    ['Why does TLS cost broker CPU on reads?', ['Bigger records', 'Zero-copy sendfile cannot be used; data is encrypted in user space', 'More partitions', 'Compression'], 1, 'No zero-copy.'],
  ],
},

'sasl': {
  min: 26, ref: 'KDG ch.11 · Kafka docs: Security §7.4 (SASL) · RFC 5802/7677 (SCRAM) · KIP-255 (OAUTHBEARER), KIP-768 (OIDC), KIP-368 (re-authentication), KIP-48 (delegation tokens) · librdkafka CONFIGURATION.md',
  learn: ['Explain SASL’s role and how it combines with TLS', 'Compare PLAIN, SCRAM, GSSAPI (Kerberos) and OAUTHBEARER', 'Manage SCRAM credentials in a KRaft cluster', 'Configure OIDC/OAuth for brokers and clients', 'Use re-authentication and delegation tokens'],
  met: ['Mechanism', 'Principal', 'Secret on wire'],
  nodes: {
    cl: { x: 130, y: 220, l: 'Client', i: 'user', sub: 'orders-svc', w: 180 },
    b: { x: 500, y: 220, l: 'Broker', i: 'server', sub: 'SASL_SSL :9092', w: 200 },
    md: { k: 'db', x: 850, y: 110, l: 'Cluster metadata', sub: 'SCRAM credentials', w: 220 },
    idp: { x: 850, y: 330, l: 'Identity provider', i: 'key', sub: 'OIDC / Kerberos KDC', w: 220 },
    note: { k: 'text', x: 500, y: 450, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'SASL', h: 'SASL: pluggable authentication',
      p: ['**SASL** (Simple Authentication and Security Layer) is a framework for authentication exchanges with pluggable **mechanisms**. Kafka runs it on a listener with protocol `SASL_SSL` (TLS encryption + SASL identity) or `SASL_PLAINTEXT` (identity only, unencrypted: avoid outside labs).', 'The authenticated identity becomes the **principal** `User:<name>` used by ACLs and quotas.'],
      c: ['key', 'TLS encrypts; SASL says who you are. Use SASL_SSL.'],
      show: ['cl', 'b', 'note'], f: [['cl', 'b', 'acc2', 'TLS handshake → SASL exchange']], o: { note: { t: 'sasl.enabled.mechanisms=SCRAM-SHA-512,OAUTHBEARER · listener protocol SASL_SSL' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'PLAIN', h: 'PLAIN: username and password',
      p: ['**PLAIN** sends the username and password to the broker (inside TLS) and the broker checks them, by default against a static JAAS file, or via a custom callback handler (LDAP, vault). Simple and widely supported.', 'Risks: the broker sees the password, static files need restarts to change, and without TLS the password crosses the network in clear text.'],
      c: ['warn', 'PLAIN without TLS exposes passwords; with static JAAS files, rotation needs restarts.'],
      f: [['cl', 'b', 'warn', 'user + password']], o: { b: { sub: 'PLAIN: checks JAAS / callback' } }, m: ['PLAIN', 'User:orders-svc', 'password (in TLS)'] },
    { tag: 'CONCEPT', n: 'SCRAM', h: 'SCRAM: challenge–response with salted hashes',
      p: ['**SCRAM-SHA-256/512** never sends the password. The cluster stores a **salt, iteration count, StoredKey and ServerKey** derived with PBKDF2. Client and broker exchange nonces; the client sends a **proof** computed from the password and the conversation; the broker verifies it against StoredKey and returns its own signature, so both sides authenticate each other.', 'Nonces differ each time, so a captured exchange cannot be replayed.'],
      c: ['key', 'SCRAM: password never on the wire, mutual authentication, replay-resistant.'],
      add: ['md'], f: [['cl', 'b', 'good', 'client proof'], ['b', 'cl', 'good', 'server signature'], ['md', 'b', 'acc2', 'StoredKey']], o: { b: { s: 'good', sub: 'SCRAM-SHA-512 verified' } }, m: ['SCRAM-SHA-512', 'User:orders-svc', 'proof only'] },
    { tag: 'CONCEPT', n: 'SCRAM ops', h: 'Managing SCRAM credentials',
      p: ['SCRAM credentials live in **cluster metadata** (KRaft) and can be changed online: `kafka-configs.sh --bootstrap-server … --alter --add-config \'SCRAM-SHA-512=[iterations=8192,password=…]\' --entity-type users --entity-name orders-svc`.', 'Brokers need a credential for inter-broker SASL before the cluster can start: in KRaft add it at format time with `kafka-storage.sh format --add-scram`. Rotate passwords by adding the new one and updating clients; delete with `--delete-config`.'],
      c: ['tip', 'SCRAM users are dynamic: no broker restarts to add or rotate.'],
      o: { md: { s: 'good', sub: 'orders-svc: SCRAM-SHA-512, 8192 iterations' }, note: { t: 'kafka-storage.sh format … --add-scram \'SCRAM-SHA-512=[name=admin,password=…]\'' } } },
    { tag: 'CONCEPT', n: 'Kerberos', h: 'GSSAPI: Kerberos',
      p: ['**GSSAPI** authenticates with Kerberos tickets from a KDC (often Active Directory). Each broker has a service principal (`kafka/broker1.example.com@EXAMPLE.COM`) and keytab; clients obtain tickets. Principals are mapped with `sasl.kerberos.principal.to.local.rules`.', 'Strong and centralised, common in Hadoop-era enterprises, but operationally heavy: keytabs, DNS-correct hostnames, clock sync.'],
      c: ['tip', 'Use Kerberos if the organisation already runs it; otherwise prefer SCRAM or OIDC.'],
      add: ['idp'], f: [['idp', 'cl', 'acc2', 'ticket'], ['cl', 'b', 'good', 'GSSAPI']], o: { idp: { sub: 'Kerberos KDC' } }, m: ['GSSAPI', 'User:orders-svc', 'ticket'] },
    { tag: 'CONCEPT', n: 'OAUTHBEARER', h: 'OAUTHBEARER with OIDC',
      p: ['With **OAUTHBEARER** the client obtains a **JWT access token** from an identity provider (client-credentials flow) and presents it; since KIP-768 (3.1) brokers validate tokens against the provider’s **JWKS** keys, issuer and audience. The principal comes from a claim (`sub` by default).', 'Benefits: central identity, short-lived tokens, no passwords stored in Kafka. librdkafka supports it with `sasl.oauthbearer.method=oidc`.'],
      c: ['key', 'OIDC: short-lived tokens, central identity, principal from a JWT claim.'],
      f: [['idp', 'cl', 'acc2', 'JWT (5 min)'], ['cl', 'b', 'good', 'OAUTHBEARER token']], o: { idp: { sub: 'OIDC provider (JWKS)' }, b: { sub: 'validates iss, aud, exp, signature' } }, m: ['OAUTHBEARER', 'User:orders-svc (sub)', 'short-lived token'] },
    { tag: 'CONCEPT', n: 'Re-auth', h: 'Re-authentication',
      p: ['Kafka connections are long-lived: authenticate once, then stay open for days. Revoked passwords or expired tokens would keep working. **KIP-368** adds `connections.max.reauth.ms` (default 0 = off): brokers force clients to re-authenticate within that interval or disconnect them.', 'Enable it with OAUTHBEARER so connections cannot outlive their tokens, and to make SCRAM credential removal take effect quickly.'],
      c: ['warn', 'Without re-authentication, revoking a credential does not cut existing connections.'],
      o: { note: { t: 'listener.name.sasl_ssl.oauthbearer.connections.max.reauth.ms=300000' } } },
    { tag: 'CONCEPT', n: 'Tokens', h: 'Delegation tokens',
      p: ['Distributed jobs (Spark, Flink) with hundreds of workers should not distribute Kerberos keytabs or passwords. **Delegation tokens** (KIP-48) are created by an authenticated user, shared with workers, and used with SCRAM to authenticate as that user, with an expiry and renewal.', 'Tokens are created with `kafka-delegation-tokens.sh --create` and can be expired early.'],
      c: ['tip', 'Delegation tokens avoid shipping primary credentials to many workers.'],
      o: { note: { t: 'kafka-delegation-tokens.sh --create --max-life-time-period -1 --command-config admin.properties' } } },
    { tag: 'TRADE-OFF', n: 'Choosing', h: 'Trade-off: which mechanism?',
      table: [['Mechanism', 'Secret on wire', 'Central identity', 'Ops cost'], ['PLAIN', 'Password (in TLS)', 'Via callback', 'Low'], ['SCRAM', 'No (proof)', 'No (in Kafka)', 'Low'], ['GSSAPI', 'No (tickets)', 'Yes (KDC)', 'High'], ['OAUTHBEARER/OIDC', 'Short-lived token', 'Yes (IdP)', 'Medium'], ['mTLS (lesson 1)', 'No (certs)', 'PKI', 'Medium']],
      p: ['Several mechanisms can be enabled on one listener, easing migrations.'],
      c: ['tip', 'Default today: SCRAM for simplicity, OIDC for central identity, mTLS where PKI exists.'],
      o: { note: { t: 'Migrate by enabling both mechanisms, moving clients, then disabling the old one' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: SASL',
      table: [['Topic', 'Takeaway'], ['Protocol', 'SASL_SSL, never SASL_PLAINTEXT in prod'], ['PLAIN', 'Simple; password to broker'], ['SCRAM', 'Salted, challenge–response, dynamic users'], ['GSSAPI', 'Kerberos enterprises'], ['OAUTHBEARER', 'OIDC tokens, JWKS validation'], ['Re-auth', 'connections.max.reauth.ms']],
      c: ['key', 'Identity first, then ACLs can mean something.'],
      o: { note: { t: 'Next: authorisation with ACLs.' } } },
  ],
  code: { title: 'PYTHON · HOW SCRAM-SHA-512 PROVES A PASSWORD WITHOUT SENDING IT (simplified RFC 5802)', src: `
import base64
import hashlib
import hmac
import os

H = hashlib.sha512                              # SCRAM-SHA-512

def hmac_(key, msg):
    return hmac.new(key, msg.encode() if isinstance(msg, str) else msg, H).digest()

def xor(a, b):
    return bytes(x ^ y for x, y in zip(a, b))

# --- what the cluster stores for user "orders-svc" (never the password itself) ---
password, salt, iterations = "s3cret-from-vault", os.urandom(16), 4096
salted = hashlib.pbkdf2_hmac("sha512", password.encode(), salt, iterations)
stored_key = H(hmac_(salted, "Client Key")).digest()
server_key = hmac_(salted, "Server Key")
print("stored credential: salt, iterations, StoredKey, ServerKey (no password)")

# --- one authentication exchange (RFC 5802 / 7677), simplified ---
client_nonce = base64.b64encode(os.urandom(18)).decode()
server_nonce = client_nonce + base64.b64encode(os.urandom(18)).decode()
auth_message = f"n=orders-svc,r={client_nonce},r={server_nonce},s={salt.hex()},i={iterations}"

# client: derives keys from the password + salt the server sent, then proves knowledge
c_salted = hashlib.pbkdf2_hmac("sha512", password.encode(), salt, iterations)
c_client_key = hmac_(c_salted, "Client Key")
client_proof = xor(c_client_key, hmac_(H(c_client_key).digest(), auth_message))

# server: recovers ClientKey from the proof and checks it hashes to StoredKey
recovered = xor(client_proof, hmac_(stored_key, auth_message))
print("server accepts client:", H(recovered).digest() == stored_key)

# server proves it also knows the credential (mutual authentication)
server_signature = hmac_(server_key, auth_message)
client_expects = hmac_(hmac_(c_salted, "Server Key"), auth_message)
print("client accepts server:", hmac.compare_digest(server_signature, client_expects))

# a wrong password fails, and a replayed proof fails because nonces change
bad = hashlib.pbkdf2_hmac("sha512", b"guess", salt, iterations)
bad_key = hmac_(bad, "Client Key")
bad_proof = xor(bad_key, hmac_(H(bad_key).digest(), auth_message))
print("wrong password accepted:", H(xor(bad_proof, hmac_(stored_key, auth_message))).digest() == stored_key)
# Real client (confluent-kafka):
# {"security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512",
#  "sasl.username": "orders-svc", "sasl.password": os.environ["KAFKA_PASSWORD"]}
# OIDC: {"sasl.mechanism": "OAUTHBEARER", "sasl.oauthbearer.method": "oidc",
#  "sasl.oauthbearer.client.id": "...", "sasl.oauthbearer.client.secret": "...",
#  "sasl.oauthbearer.token.endpoint.url": "https://idp.example.com/oauth2/token"}` },
  quiz: [
    ['Which SASL mechanism never sends the password and stores only salted keys?', ['PLAIN', 'SCRAM', 'ANONYMOUS', 'SASL_PLAINTEXT'], 1, 'Challenge–response.'],
    ['What does connections.max.reauth.ms enforce?', ['Faster logins', 'Periodic re-authentication of long-lived connections', 'Token creation', 'TLS rotation'], 1, 'KIP-368.'],
    ['Where does a broker validate OIDC tokens?', ['ZooKeeper', 'Against the identity provider’s JWKS keys, issuer and audience', 'In the client', 'It does not'], 1, 'KIP-768.'],
  ],
},

'acls': {
  min: 26, ref: 'KDG ch.11 · Kafka docs: Security §7.5 (Authorization and ACLs), §7.4 operations table · KIP-801 (StandardAuthorizer for KRaft) · KIP-290 (prefixed ACLs) · KIP-679 (idempotent producer by default)',
  learn: ['Explain how a broker authorizes each request with resource, operation and principal', 'Use literal and prefixed resource patterns, and allow vs deny', 'Grant least-privilege ACLs for producers, consumers, transactions and Streams apps', 'Configure StandardAuthorizer, super.users and the no-ACL default', 'Audit and manage ACLs with kafka-acls.sh and the Admin API'],
  met: ['Request', 'Matching ACLs', 'Decision'],
  nodes: {
    cl: { x: 130, y: 210, l: 'Client', i: 'user', sub: 'User:orders-svc', w: 180 },
    b: { x: 470, y: 210, l: 'Broker', i: 'server', sub: 'StandardAuthorizer', w: 220 },
    md: { k: 'db', x: 830, y: 120, l: 'Cluster metadata', sub: 'ACL bindings', w: 240 },
    adm: { x: 830, y: 320, l: 'Admin', i: 'gear', sub: 'kafka-acls.sh', w: 200 },
    note: { k: 'text', x: 500, y: 450, w: 780, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Authorizer', h: 'Authentication says who; authorization says what',
      p: ['After TLS or SASL establish a **principal**, every request (Produce, Fetch, Metadata, JoinGroup, CreateTopics…) is checked by the broker’s **authorizer**. In KRaft clusters that is `authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer` (KIP-801); ACLs are stored in the cluster metadata log, so every broker and controller has the same view.', 'Without an authorizer configured, any authenticated client can do anything.'],
      c: ['key', 'No authorizer = no authorization. Configure one on brokers and controllers.'],
      show: ['cl', 'b', 'note'], f: [['cl', 'b', 'acc2', 'Produce orders']], o: { note: { t: 'authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer' } }, m: ['Produce orders', '–', '–'] },
    { tag: 'CONCEPT', n: 'ACL anatomy', h: 'Anatomy of an ACL binding',
      p: ['An ACL binding reads: **principal** P is **Allowed/Denied** **operation** O on **resource** R (type + name + pattern) from **host** H.', 'Resource types: `Topic`, `Group`, `Cluster`, `TransactionalId`, `DelegationToken`, `User`. Operations include Read, Write, Create, Delete, Alter, Describe, ClusterAction, DescribeConfigs, AlterConfigs, IdempotentWrite and All.'],
      c: ['tip', 'Read it as a sentence: User:billing is allowed Read on Topic:orders from any host.'],
      add: ['md'], f: [['md', 'b', 'acc2', 'ACL bindings']], o: { md: { sub: 'ALLOW Write Topic:orders' } }, m: ['Produce orders', 'Allow Write Topic:orders', '–'] },
    { tag: 'CONCEPT', n: 'Decision', h: 'How a decision is made',
      p: ['For each request the authorizer collects the ACLs matching the principal (or `User:*`), the host (or `*`), the resource and the operation. **Any matching Deny wins**; otherwise any matching Allow permits; otherwise the request is denied.', 'If no ACL at all exists for the resource, `allow.everyone.if.no.acl.found` decides (default **false**: deny). Principals in `super.users` skip the checks entirely.'],
      c: ['key', 'Deny beats allow; no match means deny (by default).'],
      f: [['cl', 'b', 'acc2', 'Write Topic:orders'], ['b', 'cl', 'good', 'ALLOWED']], o: { b: { s: 'good', sub: 'Allow Write matched' } }, m: ['Write Topic:orders', '1 Allow', 'ALLOWED'] },
    { tag: 'CONCEPT', n: 'Implied', h: 'Implied operations',
      p: ['Some operations imply others: **Read, Write, Delete or Alter imply Describe** on the same resource, and **AlterConfigs implies DescribeConfigs**. A producer allowed Write on a topic can fetch its metadata without a separate Describe ACL.', 'All covers every operation on the resource, convenient for an application’s own namespace but too broad for shared topics.'],
      c: ['tip', 'Write implies Describe; you rarely need explicit Describe ACLs for clients.'],
      f: [['cl', 'b', 'acc2', 'Describe Topic:orders']], o: { b: { s: 'good', sub: 'Describe implied by Write' } }, m: ['Describe Topic:orders', 'Write (implies Describe)', 'ALLOWED'] },
    { tag: 'CONCEPT', n: 'Patterns', h: 'Literal and prefixed patterns',
      p: ['A **LITERAL** pattern matches one name exactly; the literal name `*` matches every resource of that type. A **PREFIXED** pattern (KIP-290, 2.0) matches every name starting with the prefix, for example `--resource-pattern-type prefixed --topic payments.`', 'Prefixes make ownership by naming convention practical: a team owns `payments.*`, and new topics are covered without new ACLs.'],
      c: ['key', 'Prefixed ACLs + naming conventions = scalable least privilege.'],
      o: { md: { sub: 'All Topic:payments. (PREFIXED)' }, note: { t: 'kafka-acls.sh --add --allow-principal User:payments --operation All --topic payments. --resource-pattern-type prefixed' } }, m: ['Write payments.refunds', 'Prefixed payments.', 'ALLOWED'] },
    { tag: 'EXAMPLE', n: 'Producer', h: 'Least privilege: a producer',
      p: ['A plain producer needs **Write** on its topics (Describe is implied). Since 3.0 producers are idempotent by default; on 3.0+ brokers Write on the topic is enough, while older brokers also wanted **IdempotentWrite** on the Cluster.', 'A **transactional** producer additionally needs **Write** (and Describe) on its **TransactionalId** resource, and Read on the consumer group if it calls send_offsets_to_transaction.'],
      c: ['tip', 'Shortcut: kafka-acls.sh --add --allow-principal User:orders-svc --producer --topic orders.'],
      f: [['cl', 'b', 'good', 'InitProducerId orders-tx-3']], o: { cl: { sub: 'transactional producer' }, note: { t: '--producer --topic orders  +  --operation Write --transactional-id orders-tx- --resource-pattern-type prefixed' } }, m: ['InitProducerId orders-tx-3', 'Write TxnId orders-tx-*', 'ALLOWED'] },
    { tag: 'EXAMPLE', n: 'Consumer', h: 'Least privilege: a consumer',
      p: ['A consumer in a group needs **Read** on the topic and **Read** on the **Group** (to join, sync and commit offsets). Missing the group ACL gives `GroupAuthorizationException`; missing the topic ACL gives `TopicAuthorizationException`.', 'The `--consumer --topic orders --group billing` shortcut adds both.'],
      c: ['warn', 'Consumers need two resources: the topic and the group.'],
      f: [['cl', 'b', 'warn', 'JoinGroup analytics']], o: { cl: { sub: 'User:billing' }, b: { s: 'warn', sub: 'no ACL on Group:analytics' } }, m: ['JoinGroup analytics', 'none', 'DENIED'] },
    { tag: 'EXAMPLE', n: 'Streams/Connect', h: 'Applications that create topics',
      p: ['Kafka Streams creates internal repartition and changelog topics named `<application.id>-…`, so it needs Create/Read/Write (often **All**) on Topic **prefixed** `<application.id>`, Read on its input topics, Write on outputs, and Read on its Group `<application.id>`. Under EOS v2 it also needs Write on TransactionalId prefixed by the application id.', 'Connect workers need access to their internal topics, the group, and the connectors’ data topics.'],
      c: ['tip', 'Prefix ACLs on application.id cover Streams internal topics.'],
      f: [['cl', 'b', 'good', 'Create …-changelog']], o: { cl: { sub: 'User:router (Streams)' }, b: { s: 'good', sub: 'All prefixed router-app-' } }, m: ['Create changelog topic', 'All prefixed router-app-', 'ALLOWED'] },
    { tag: 'CONCEPT', n: 'Deny & host', h: 'Deny rules and host restrictions',
      p: ['Deny ACLs carve exceptions out of broad allows, for example denying Read on a sensitive topic to `User:*` from a decommissioned subnet. Because deny wins, a mis-scoped deny can block everyone; prefer narrow allows over broad allow + deny.', 'Host matching uses the client IP the broker sees; behind NAT or proxies it is weak protection. Rely on network policy and authentication instead.'],
      c: ['warn', 'Deny wins everywhere it matches: use it sparingly and narrowly.'],
      f: [['cl', 'b', 'bad', 'Read orders from 10.9.9.9']], o: { b: { s: 'bad', sub: 'Deny host 10.9.9.9 wins' } }, m: ['Read orders (10.9.9.9)', 'Allow + Deny', 'DENIED'] },
    { tag: 'OPERATE', n: 'Operate', h: 'Managing and auditing ACLs',
      p: ['Manage ACLs with `kafka-acls.sh --bootstrap-server … --command-config admin.properties --add/--remove/--list`, or the Admin API (`create_acls`, `describe_acls`, `delete_acls` in confluent-kafka). Keep them in Git and apply them from CI (GitOps), so every grant is reviewed.', 'Brokers log authorization decisions to the `kafka.authorizer.logger`: denials at INFO, allows at DEBUG. Route that log to your SIEM for audits.'],
      c: ['tip', 'ACLs as code: reviewed, versioned, reproducible.'],
      add: ['adm'], f: [['adm', 'md', 'acc2', 'CreateAcls (from CI)']], o: { adm: { sub: 'acls.yaml → Admin API' }, note: { t: 'super.users=User:admin;User:controller  ·  allow.everyone.if.no.acl.found=false' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: ACLs',
      table: [['Topic', 'Takeaway'], ['Authorizer', 'StandardAuthorizer in KRaft'], ['Decision', 'Deny wins, then allow, else deny'], ['Patterns', 'LITERAL, PREFIXED, * wildcard'], ['Producer', 'Write topic (+ TransactionalId)'], ['Consumer', 'Read topic + Read group'], ['Streams', 'Prefixed on application.id'], ['Ops', 'super.users, ACLs as code, audit log']],
      c: ['key', 'Least privilege by principal and naming convention.'],
      o: { note: { t: 'Next: quotas, protecting the cluster from noisy clients.' } } },
  ],
  code: { title: 'PYTHON · HOW THE AUTHORIZER DECIDES (simplified StandardAuthorizer)', src: `
SUPER_USERS = {"User:admin"}
IMPLIES_DESCRIBE = {"Read", "Write", "Delete", "Alter"}

# (principal, permission, operation, resource_type, pattern_type, name, host)
ACLS = [
    ("User:orders-svc", "Allow", "Write", "Topic", "LITERAL", "orders", "*"),
    ("User:orders-svc", "Allow", "Write", "TransactionalId", "PREFIXED", "orders-tx-", "*"),
    ("User:billing", "Allow", "Read", "Topic", "LITERAL", "orders", "*"),
    ("User:billing", "Allow", "Read", "Group", "LITERAL", "billing", "*"),
    ("User:router", "Allow", "All", "Topic", "PREFIXED", "router-app-", "*"),   # Streams internals
    ("User:*", "Deny", "Read", "Topic", "LITERAL", "orders", "10.9.9.9"),        # a bad host
]

def matches(acl, principal, operation, rtype, name, host):
    p, _, op, rt, pattern, rname, h = acl
    if rt != rtype or p not in (principal, "User:*") or h not in (host, "*"):
        return False
    if op not in (operation, "All") and not (operation == "Describe" and op in IMPLIES_DESCRIBE):
        return False
    return name == rname if pattern == "LITERAL" else name.startswith(rname)

def authorize(principal, operation, rtype, name, host="10.0.0.5"):
    if principal in SUPER_USERS:
        return "ALLOWED (super user)"
    hits = [a for a in ACLS if matches(a, principal, operation, rtype, name, host)]
    if any(a[1] == "Deny" for a in hits):
        return "DENIED (explicit deny wins)"
    if any(a[1] == "Allow" for a in hits):
        return "ALLOWED"
    return "DENIED (no matching ACL)"          # allow.everyone.if.no.acl.found=false

checks = [
    ("User:orders-svc", "Write", "Topic", "orders"),
    ("User:orders-svc", "Describe", "Topic", "orders"),            # implied by Write
    ("User:orders-svc", "Read", "Topic", "orders"),
    ("User:orders-svc", "Write", "TransactionalId", "orders-tx-3"),
    ("User:billing", "Read", "Topic", "orders"),
    ("User:billing", "Read", "Group", "analytics"),
    ("User:router", "Create", "Topic", "router-app-KSTREAM-AGG-changelog"),
    ("User:admin", "Delete", "Topic", "orders"),
]
for principal, op, rtype, name in checks:
    print(f"{principal:16s} {op:9s} {rtype}:{name:28s} {authorize(principal, op, rtype, name)}")
print("billing from 10.9.9.9:", authorize("User:billing", "Read", "Topic", "orders", host="10.9.9.9"))
# Real ACL management with confluent-kafka's Admin API:
# from confluent_kafka.admin import AclBinding, ResourceType, ResourcePatternType
# from confluent_kafka.admin import AclOperation, AclPermissionType
# binding = AclBinding(ResourceType.TOPIC, "orders", ResourcePatternType.LITERAL,
#                      "User:billing", "*", AclOperation.READ, AclPermissionType.ALLOW)
# admin.create_acls([binding])` },
  quiz: [
    ['A consumer can read the topic but gets GroupAuthorizationException. What is missing?', ['Write on the topic', 'Read on the consumer group', 'ClusterAction', 'Describe on the cluster'], 1, 'Consumers need the group ACL too.'],
    ['An Allow and a Deny both match a request. Result?', ['Allowed', 'Denied', 'Depends on order', 'Error'], 1, 'Deny wins.'],
    ['Which pattern type lets a team own all topics named payments.*?', ['LITERAL', 'PREFIXED', 'MATCH', 'REGEX'], 1, 'KIP-290.'],
  ],
},

'quotas': {
  min: 24, ref: 'KDG ch.3 & ch.12 · Kafka docs: Operations §6.x / Design §4.9 (Quotas) · KIP-13 (quotas), KIP-55 (user quotas), KIP-124 (request quotas), KIP-219 (throttle behaviour), KIP-599 (controller mutation quota), KIP-546 (client quota API)',
  learn: ['Explain why multi-tenant clusters need quotas', 'Configure byte-rate, request-percentage and controller-mutation quotas', 'Resolve which quota applies from the user and client-id hierarchy', 'Describe how brokers throttle clients and how clients observe it', 'Monitor throttling and size quotas for tenants'],
  met: ['Client rate', 'Quota', 'Throttle'],
  nodes: {
    p1: { x: 140, y: 140, l: 'orders-api', i: 'user', sub: 'User:orders-svc', w: 200 },
    p2: { x: 140, y: 310, l: 'batch-loader', i: 'user', sub: 'User:etl', w: 200 },
    b: { x: 510, y: 220, l: 'Broker', i: 'server', sub: 'quota managers', w: 220 },
    md: { k: 'db', x: 850, y: 140, l: 'Cluster metadata', sub: 'client quotas', w: 220 },
    plt: { k: 'plot', x: 850, y: 320, w: 240, h: 120, l: 'MB/s vs quota' },
    note: { k: 'text', x: 500, y: 460, w: 780, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Noisy neighbour', h: 'Why quotas: the noisy neighbour',
      p: ['A shared cluster serves many applications. One misbehaving client, such as a batch job re-sending a backfill, a consumer replaying 30 days from offset 0, or a tight loop of metadata requests, can saturate broker network, disk or request threads and raise latency for everyone.', '**Quotas** cap what a client can consume so the rest keep their SLOs (KIP-13, KIP-55, KIP-124).'],
      c: ['key', 'Quotas protect tenants from each other, not data from attackers.'],
      show: ['p1', 'p2', 'b', 'note'], f: [['p1', 'b', 'acc2', '8 MB/s'], ['p2', 'b', 'bad', '400 MB/s backfill']], o: { b: { s: 'bad', sub: 'network saturated' }, note: { t: 'p99 produce latency for orders-api: 4 ms → 900 ms' } }, m: ['400 MB/s', 'none', '–'] },
    { tag: 'CONCEPT', n: 'Types', h: 'Three kinds of quota',
      p: ['**Byte-rate quotas**: `producer_byte_rate` and `consumer_byte_rate`, bytes per second per broker.', '**Request quotas** (KIP-124): `request_percentage`, the share of broker network and I/O thread time a client may use (100 = one full thread). **Controller mutation quota** (KIP-599): `controller_mutation_rate` limits topic and partition create/delete operations per second.'],
      c: ['tip', 'Byte rates cap volume; request percentage caps CPU-heavy chatty clients.'],
      add: ['md'], o: { md: { sub: 'byte rates · request %' } } },
    { tag: 'CONCEPT', n: 'Per broker', h: 'Quotas are per broker',
      p: ['Each broker enforces quotas independently on the traffic it receives. A `producer_byte_rate` of 10 MB/s lets a client send up to 10 MB/s **to each broker** it talks to; with partitions led by 6 brokers it could reach 60 MB/s cluster-wide.', 'Plan tenant capacity with that in mind, and remember replication traffic between brokers is not counted against client quotas.'],
      c: ['warn', 'Cluster-wide throughput = quota × number of brokers the client reaches.'],
      o: { note: { t: '10 MB/s quota × 6 leader brokers = up to 60 MB/s for one client' } } },
    { tag: 'CONCEPT', n: 'Entities', h: 'Who a quota applies to: user and client-id',
      p: ['Quotas are attached to the authenticated **user** principal, the **client.id**, or both. Defaults can be set with `<default>`. The broker picks the **most specific** match in this order: user + client-id, user + default client, user, default user + client-id, default user + default client, default user, client-id, default client-id.', 'User-based quotas are safer: client.id is chosen by the client and can be spoofed.'],
      c: ['key', 'Most specific match wins; prefer user quotas on authenticated clusters.'],
      o: { md: { sub: 'users/orders-svc · users/<default>' }, note: { t: 'kafka-configs.sh --alter --add-config producer_byte_rate=10485760 --entity-type users --entity-name orders-svc' } }, m: ['–', 'user=orders-svc: 10 MB/s', '–'] },
    { tag: 'CONCEPT', n: 'Throttle', h: 'How throttling works',
      p: ['The broker measures each client’s rate over a sliding window (`quota.window.num`=11 samples of `quota.window.size.seconds`=1). If the rate exceeds the quota it computes a delay: **(rate − quota) / quota × window**.', 'Since KIP-219 (2.0) the broker answers immediately with `throttle_time_ms` set and **mutes the channel** for that time; well-behaved clients also back off. Throttled clients are slowed down, never sent errors.'],
      c: ['key', 'Throttling delays responses; it does not reject or drop data.'],
      add: ['plt'], f: [['p2', 'b', 'warn', '10.5 MB/s avg vs quota 10'], ['b', 'p2', 'warn', 'throttle_time_ms=550']], o: { b: { s: 'warn', sub: 'mute channel 550 ms' }, p2: { sub: 'quota 10 MB/s' } }, m: ['10.5 MB/s (11 s window)', '10 MB/s', '550 ms'] },
    { tag: 'EXAMPLE', n: 'Converges', h: 'The rate converges to the quota',
      p: ['In the simulation below a producer wants 15 MB/s against a 10 MB/s quota. After a few seconds of alternating sends and mutes, its average settles at about **10 MB/s**.', 'For the client it looks like higher latency and lower throughput: buffer.memory fills, so send() may block (`max.block.ms`), and timeouts may fire if delivery.timeout.ms is short.'],
      c: ['warn', 'Throttled producers fill their buffers: watch for BufferExhausted or local queue full.'],
      o: { plt: { l: '15 → ~10 MB/s', pts: [[5, 94, '', 'bad'], [20, 47, '', 'hl'], [35, 70, '', 'bad'], [50, 59, '', 'hl'], [65, 64, '', 'hl'], [80, 62, '', 'hl'], [95, 63, '', 'hl'], [8, 62, 'quota 10', 'q']] }, b: { s: 'good', sub: 'rate ≈ quota' } }, m: ['15 MB/s wanted', '10 MB/s', '≈10.2 MB/s avg'] },
    { tag: 'CONCEPT', n: 'Request %', h: 'Request percentage quotas',
      p: ['Some clients send few bytes but many requests: consumers with `fetch.max.wait.ms=0`, producers with linger.ms=0 and tiny batches, admin tools polling metadata. `request_percentage` caps the time their requests spend in network and I/O threads, measured as a percentage of one thread per sample window.', 'With 8 I/O threads and 3 network threads a broker has 1100% to share; a quota of 50 means half a thread.'],
      c: ['tip', 'Use request quotas against chatty clients that byte rates miss.'],
      f: [['p1', 'b', 'warn', '20,000 tiny requests/s']], o: { p1: { sub: 'linger.ms=0, 1 KB batches' }, b: { s: 'warn', sub: 'request_percentage=50 hit' } }, m: ['20k req/s', '50% of a thread', 'throttled'] },
    { tag: 'CONCEPT', n: 'Mutations', h: 'Controller mutation quotas',
      p: ['Creating or deleting thousands of partitions at once floods the controller and slows every metadata change in the cluster. KIP-599 (2.7) adds `controller_mutation_rate`: partitions created or deleted per second, per user or client-id.', 'Requests that exceed it are rejected with `THROTTLING_QUOTA_EXCEEDED` (newer clients retry after the throttle time).'],
      c: ['tip', 'Protect the controller from automation that creates topics in bulk.'],
      o: { md: { sub: 'controller_mutation_rate=10' }, note: { t: 'A script creating 500 topics × 12 partitions at 10 partitions/s takes 10 minutes' } } },
    { tag: 'OPERATE', n: 'Configure', h: 'Configuring quotas',
      p: ['Quotas are dynamic and stored in cluster metadata: `kafka-configs.sh --bootstrap-server … --alter --add-config \'producer_byte_rate=10485760,consumer_byte_rate=20971520\' --entity-type users --entity-name etl`, or the Admin API (`alterClientQuotas`, KIP-546).', 'Set a conservative `<default>` user quota so new tenants start limited, and grant higher quotas explicitly.'],
      c: ['tip', 'Default quota for everyone, explicit raises for known heavy tenants.'],
      f: [['md', 'b', 'acc2', 'quota update (no restart)']], o: { md: { s: 'good', sub: 'users/<default>: 5 MB/s' }, note: { t: 'kafka-configs.sh --alter --add-config producer_byte_rate=5242880 --entity-type users --entity-default' } } },
    { tag: 'OPERATE', n: 'Monitor', h: 'Monitoring throttling',
      p: ['Brokers expose per-user/client metrics under `kafka.server:type=Produce|Fetch|Request,user=…,client-id=…`: `byte-rate`, `throttle-time`. Clients report `produce-throttle-time-avg/max` and `fetch-throttle-time-avg/max`; librdkafka reports `throttle` in its statistics JSON.', 'Alert when a tenant is throttled persistently: either they need more quota (capacity planning) or they misbehave.'],
      c: ['key', 'Persistent throttling is a capacity conversation, not a broker problem.'],
      o: { plt: { l: 'throttle-time by user' }, note: { t: 'Alert: produce-throttle-time-avg > 100 ms for 15 min on user etl' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: quotas',
      table: [['Topic', 'Takeaway'], ['Purpose', 'Protect tenants from noisy neighbours'], ['Byte rate', 'producer/consumer_byte_rate per broker'], ['Request %', 'Share of thread time'], ['Mutation', 'controller_mutation_rate'], ['Matching', 'Most specific user/client-id wins'], ['Enforcement', 'Delay via throttle_time_ms and mute']],
      c: ['key', 'Security plus quotas make a shared cluster safe for many teams.'],
      o: { note: { t: 'Next module: operating Kafka in production.' } } },
  ],
  code: { title: 'PYTHON · QUOTA RESOLUTION AND THROTTLING (simplified ClientQuotaManager)', src: `
# Part 1: which quota applies? (most specific match wins, Kafka docs 7.4 precedence)
QUOTAS = {                                  # (user, client_id) -> producer_byte_rate, bytes/s
    ("orders-svc", "orders-api"): 20_000_000,
    ("orders-svc", None): 10_000_000,
    ("<default>", None): 5_000_000,
    (None, "<default>"): 1_000_000,
}
ORDER = [("u", "c"), ("u", "<default>"), ("u", None), ("<default>", "c"),
         ("<default>", "<default>"), ("<default>", None), (None, "c"), (None, "<default>")]

def resolve(user, client_id):
    for u, c in ORDER:
        key = (user if u == "u" else u, client_id if c == "c" else c)
        if key in QUOTAS:
            return key, QUOTAS[key]
    return None, None                        # unlimited

for user, cid in [("orders-svc", "orders-api"), ("orders-svc", "batch"), ("billing", "x"), (None, "legacy")]:
    key, rate = resolve(user, cid)
    print(f"user={user!s:11s} client={cid:11s} -> quota {key} = {rate / 1e6:.0f} MB/s")

# Part 2: throttling a producer that wants 15 MB/s against a 10 MB/s quota
QUOTA, SAMPLES = 10.0, 11                  # MB/s; quota.window.num=11 x 1 s samples
window, muted_until, sent = [], 0.0, []
for second in range(40):
    want = 15.0
    allowed = max(0.0, min(1.0, second + 1 - muted_until))   # fraction of this second not muted
    got = want * allowed
    window = (window + [got])[-SAMPLES:]
    rate = sum(window) / len(window)
    if rate > QUOTA:                                         # broker computes a delay and mutes the channel
        throttle = (rate - QUOTA) / QUOTA * len(window)      # seconds, as in ClientQuotaManager
        muted_until = second + 1 + throttle
    sent.append(got)
print("first 5 s MB/s :", [round(x, 1) for x in sent[:5]])
print("avg last 20 s  :", round(sum(sent[-20:]) / 20, 2), "MB/s (quota 10)")
# Real client view (confluent-kafka): enable statistics and read throttle times
# p = Producer({"bootstrap.servers": "...", "statistics.interval.ms": 5000,
#               "stats_cb": lambda js: print(json.loads(js)["brokers"])})   # each broker has "throttle"` },
  quiz: [
    ['A producer has producer_byte_rate 10 MB/s and leads on 4 brokers. Maximum cluster-wide rate?', ['10 MB/s', '40 MB/s', '2.5 MB/s', 'Unlimited'], 1, 'Quotas are per broker.'],
    ['What does a broker do when a client exceeds its quota?', ['Returns an error', 'Delays the response and mutes the channel', 'Drops the data', 'Closes the connection'], 1, 'Throttle, not reject.'],
    ['Which quota limits clients that send many tiny requests?', ['producer_byte_rate', 'request_percentage', 'controller_mutation_rate', 'consumer_byte_rate'], 1, 'Thread time.'],
  ],
},
};
