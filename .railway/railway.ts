import {
  defineRailway,
  image,
  postgres,
  project,
  service,
  volume,
} from "railway/iac";


export default defineRailway(() => {

  // basic db powered by postgres
  const db = postgres("postgres");

  // Kafka setup including
  // Railway's defaults for a new volume, pinned so plans don't try to clear them.
  const kafkaVol = volume("kafka-data", { sizeMB: 500, region: "iad" });
  const kafka = service("kafka-native", {
    source: image("apache/kafka-native:latest"),
    volumeMounts: {
      "/var/lib/kafka/data": kafkaVol,
    },
    env: {
      // to access '/' dirs
      RAILWAY_RUN_UID: "0",
      // Node identity & roles
      KAFKA_NODE_ID: "1",
      KAFKA_PROCESS_ROLES: "broker,controller",
      CLUSTER_ID: "4L6g3nShT-eMCtK--X86sw", // any valid 22-char base64 UUID
      KAFKA_LOG_DIRS: "/var/lib/kafka/data/kraft-logs",
      // KRaft
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@${{RAILWAY_PRIVATE_DOMAIN}}:9093",
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER",
      // Listeners
      KAFKA_LISTENERS: "PLAINTEXT://[::]:29092,CONTROLLER://[::]:9093",
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://${{RAILWAY_PRIVATE_DOMAIN}}:29092",
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT",
      // topic replication configs
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1",
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1",
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1",
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0",
    },
    deploy: { restartPolicyType: "ALWAYS" },
  });

  const kafkaBootstrap = `${kafka.env.RAILWAY_PRIVATE_DOMAIN}:29092`;

  // Kafbat UI config.
  // it is a GUI for kafka.
  // more info at (https://www.kafbat.io)
  const kafbatUi = service("kafbat-ui", {
    // from ghcr, pull docker image.
    source: image("ghcr.io/kafbat/kafka-ui:latest"),
    env: {
      KAFKA_CLUSTERS_0_NAME: "railway",
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafkaBootstrap,
      DYNAMIC_CONFIG_ENABLED: "true",
      AUTH_TYPE: "LOGIN_FORM",
      SPRING_SECURITY_USER_NAME: "admin",
      // Get railway to gen password for kafbat. Gen only once not on
      // subsequent redeployments
      SPRING_SECURITY_USER_PASSWORD: { generator: "${{secret(32)}}" },
    },
    deploy: { restartPolicyType: "ALWAYS" },
  });

  // API Server Config
  const web = service("web", {
    build: { builder: "DOCKERFILE", dockerfilePath: "Dockerfile" },
    env: {
      PORT: "6700",
      KAFKA_BOOTSTRAP_SERVERS: kafkaBootstrap,
      DATABASE_URL: db.env.DATABASE_URL,
    },
    healthcheck: "/balance",
    healthcheckTimeout: 300,
    deploy: { restartPolicyType: "ALWAYS" },
  });

  return project("webhook-kafka", {
    resources: [db, kafkaVol, kafka, kafbatUi, web],
  });
});
