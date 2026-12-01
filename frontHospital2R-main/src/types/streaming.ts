export interface KafkaPartitionInfo {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
}

export interface KafkaTopicDetail {
  name: string;
  partitionsCount: number;
  replicationFactor: number;
  internal: boolean;
  configs: Record<string, string>;
  partitions: KafkaPartitionInfo[];
}

export interface KafkaTopicRequest {
  name: string;
  partitions: number;
  replicationFactor: number;
  retentionMs?: number;
  cleanupPolicy?: string;
}

export interface KafkaTopicConfigUpdate {
  retentionMs?: number;
  cleanupPolicy?: string;
  partitions?: number;
}

export interface KafkaGroupMember {
  memberId: string;
  clientId: string;
  host: string;
  assignedPartitions: string[];
}

export interface KafkaGroupOffset {
  topic: string;
  partition: number;
  currentOffset: number;
  logEndOffset: number;
  lag: number;
}

export interface KafkaConsumerGroup {
  groupId: string;
  state: string;
  coordinator: string;
  memberCount: number;
  members: KafkaGroupMember[];
  offsets: KafkaGroupOffset[];
}

export interface RabbitQueueInfo {
  name: string;
  durable: boolean;
  messageCount: number;
  consumerCount: number;
  dlqName: string | null;
  exchangeName: string | null;
  routingKey: string | null;
  arguments: Record<string, unknown>;
}

export interface RabbitQueueRequest {
  queueName: string;
  createDlq: boolean;
  exchangeName?: string;
  routingKey?: string;
}

export interface RabbitExchangeInfo {
  name: string;
  type: string;
  durable: boolean;
}

export interface RabbitExchangeRequest {
  name: string;
  type: 'direct' | 'topic' | 'fanout' | 'headers';
  durable: boolean;
}

export interface RabbitBindingRequest {
  queueName: string;
  exchangeName: string;
  routingKey: string;
}
