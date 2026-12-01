import { apiClient } from './api';
import type { ApiResponseDTO } from '../types/patient';
import type {
  KafkaConsumerGroup,
  KafkaTopicConfigUpdate,
  KafkaTopicDetail,
  KafkaTopicRequest,
  RabbitBindingRequest,
  RabbitExchangeInfo,
  RabbitExchangeRequest,
  RabbitQueueInfo,
  RabbitQueueRequest,
} from '../types/streaming';

// ==================== APACHE KAFKA ADMIN ====================

export const listKafkaTopics = async (): Promise<KafkaTopicDetail[]> => {
  const response = await apiClient.get<ApiResponseDTO<KafkaTopicDetail[]>>('/api/admin/kafka/topics');
  return response.data.data || [];
};

export const createKafkaTopic = async (payload: KafkaTopicRequest): Promise<KafkaTopicDetail> => {
  const response = await apiClient.post<ApiResponseDTO<KafkaTopicDetail>>('/api/admin/kafka/topics', payload);
  return response.data.data;
};

export const updateKafkaTopicConfig = async (
  name: string,
  payload: KafkaTopicConfigUpdate
): Promise<KafkaTopicDetail> => {
  const response = await apiClient.put<ApiResponseDTO<KafkaTopicDetail>>(
    `/api/admin/kafka/topics/${encodeURIComponent(name)}/config`,
    payload
  );
  return response.data.data;
};

export const deleteKafkaTopic = async (name: string): Promise<void> => {
  await apiClient.delete<ApiResponseDTO<void>>(`/api/admin/kafka/topics/${encodeURIComponent(name)}`);
};

export const listKafkaConsumerGroups = async (): Promise<KafkaConsumerGroup[]> => {
  const response = await apiClient.get<ApiResponseDTO<KafkaConsumerGroup[]>>('/api/admin/kafka/consumer-groups');
  return response.data.data || [];
};

// ==================== RABBITMQ ADMIN ====================

export const listRabbitQueues = async (): Promise<RabbitQueueInfo[]> => {
  const response = await apiClient.get<ApiResponseDTO<RabbitQueueInfo[]>>('/api/admin/rabbit/queues');
  return response.data.data || [];
};

export const createRabbitQueue = async (payload: RabbitQueueRequest): Promise<RabbitQueueInfo> => {
  const response = await apiClient.post<ApiResponseDTO<RabbitQueueInfo>>('/api/admin/rabbit/queues', payload);
  return response.data.data;
};

export const deleteRabbitQueue = async (name: string, deleteDlq = false): Promise<void> => {
  await apiClient.delete<ApiResponseDTO<void>>(
    `/api/admin/rabbit/queues/${encodeURIComponent(name)}`,
    { params: { deleteDlq } }
  );
};

export const listRabbitExchanges = async (): Promise<RabbitExchangeInfo[]> => {
  const response = await apiClient.get<ApiResponseDTO<RabbitExchangeInfo[]>>('/api/admin/rabbit/exchanges');
  return response.data.data || [];
};

export const createRabbitExchange = async (payload: RabbitExchangeRequest): Promise<RabbitExchangeInfo> => {
  const response = await apiClient.post<ApiResponseDTO<RabbitExchangeInfo>>('/api/admin/rabbit/exchanges', payload);
  return response.data.data;
};

export const deleteRabbitExchange = async (name: string): Promise<void> => {
  await apiClient.delete<ApiResponseDTO<void>>(`/api/admin/rabbit/exchanges/${encodeURIComponent(name)}`);
};

export const createRabbitBinding = async (payload: RabbitBindingRequest): Promise<void> => {
  await apiClient.post<ApiResponseDTO<void>>('/api/admin/rabbit/bindings', payload);
};
