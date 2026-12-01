import React, { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import axios from 'axios';
import {
  createKafkaTopic,
  createRabbitBinding,
  createRabbitExchange,
  createRabbitQueue,
  deleteKafkaTopic,
  deleteRabbitExchange,
  deleteRabbitQueue,
  listKafkaConsumerGroups,
  listKafkaTopics,
  listRabbitExchanges,
  listRabbitQueues,
  updateKafkaTopicConfig,
} from '../services/streamingAdminService';
import type {
  KafkaConsumerGroup,
  KafkaTopicDetail,
  RabbitExchangeInfo,
  RabbitQueueInfo,
} from '../types/streaming';

type SubTab = 'kafka' | 'rabbit';

const extractError = (err: unknown, fallback: string): string => {
  if (axios.isAxiosError(err)) {
    const data = err.response?.data as { message?: string } | undefined;
    return data?.message || fallback;
  }
  return fallback;
};

export const StreamingAdminPanel: React.FC = () => {
  const [subTab, setSubTab] = useState<SubTab>('kafka');
  const [error, setError] = useState<string>('');
  const [success, setSuccess] = useState<string>('');
  const [loading, setLoading] = useState<boolean>(false);

  // Kafka state
  const [topics, setTopics] = useState<KafkaTopicDetail[]>([]);
  const [consumerGroups, setConsumerGroups] = useState<KafkaConsumerGroup[]>([]);
  const [newTopicName, setNewTopicName] = useState<string>('');
  const [newTopicPartitions, setNewTopicPartitions] = useState<number>(3);
  const [newTopicReplication, setNewTopicReplication] = useState<number>(3);
  const [newTopicRetentionMs, setNewTopicRetentionMs] = useState<number>(604800000);
  const [newTopicCleanup, setNewTopicCleanup] = useState<string>('delete');

  // Inline edit state for Kafka topic config
  const [editingTopic, setEditingTopic] = useState<string | null>(null);
  const [editRetentionMs, setEditRetentionMs] = useState<string>('');
  const [editPartitions, setEditPartitions] = useState<string>('');

  // RabbitMQ state
  const [queues, setQueues] = useState<RabbitQueueInfo[]>([]);
  const [exchanges, setExchanges] = useState<RabbitExchangeInfo[]>([]);
  const [newQueueName, setNewQueueName] = useState<string>('');
  const [newQueueExchange, setNewQueueExchange] = useState<string>('hospital.exchange');
  const [newQueueRoutingKey, setNewQueueRoutingKey] = useState<string>('');
  const [newQueueCreateDlq, setNewQueueCreateDlq] = useState<boolean>(true);

  const [newExchangeName, setNewExchangeName] = useState<string>('');
  const [newExchangeType, setNewExchangeType] = useState<'direct' | 'topic' | 'fanout' | 'headers'>('direct');

  const [bindingQueue, setBindingQueue] = useState<string>('');
  const [bindingExchange, setBindingExchange] = useState<string>('hospital.exchange');
  const [bindingRoutingKey, setBindingRoutingKey] = useState<string>('');

  const loadKafkaData = async () => {
    setLoading(true);
    setError('');
    try {
      const [topicsData, groupsData] = await Promise.all([
        listKafkaTopics(),
        listKafkaConsumerGroups(),
      ]);
      setTopics(topicsData);
      setConsumerGroups(groupsData);
    } catch (err: unknown) {
      setError(extractError(err, 'No se pudo consultar Kafka. Verifica que Docker Compose esté activo.'));
    } finally {
      setLoading(false);
    }
  };

  const loadRabbitData = async () => {
    setLoading(true);
    setError('');
    try {
      const [queuesData, exchangesData] = await Promise.all([
        listRabbitQueues(),
        listRabbitExchanges(),
      ]);
      setQueues(queuesData);
      setExchanges(exchangesData);
    } catch (err: unknown) {
      setError(extractError(err, 'No se pudo consultar RabbitMQ. Verifica que Docker Compose esté activo.'));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (subTab === 'kafka') {
      loadKafkaData();
    } else {
      loadRabbitData();
    }
  }, [subTab]);

  // ==================== KAFKA HANDLERS ====================

  const handleCreateTopic = async (e: FormEvent) => {
    e.preventDefault();
    setError('');
    setSuccess('');
    try {
      await createKafkaTopic({
        name: newTopicName.trim(),
        partitions: Number(newTopicPartitions),
        replicationFactor: Number(newTopicReplication),
        retentionMs: Number(newTopicRetentionMs),
        cleanupPolicy: newTopicCleanup,
      });
      setSuccess(`Tópico Kafka '${newTopicName.trim()}' creado exitosamente.`);
      setNewTopicName('');
      await loadKafkaData();
    } catch (err: unknown) {
      setError(extractError(err, 'Error al crear el tópico Kafka.'));
    }
  };

  const handleStartEditTopic = (topic: KafkaTopicDetail) => {
    setEditingTopic(topic.name);
    setEditRetentionMs(topic.configs['retention.ms'] || '604800000');
    setEditPartitions(String(topic.partitionsCount));
    setError('');
    setSuccess('');
  };

  const handleSaveTopicConfig = async (topicName: string) => {
    setError('');
    setSuccess('');
    try {
      await updateKafkaTopicConfig(topicName, {
        retentionMs: editRetentionMs ? Number(editRetentionMs) : undefined,
        partitions: editPartitions ? Number(editPartitions) : undefined,
      });
      setSuccess(`Configuración del tópico '${topicName}' actualizada.`);
      setEditingTopic(null);
      await loadKafkaData();
    } catch (err: unknown) {
      setError(extractError(err, 'Error al actualizar la configuración del tópico.'));
    }
  };

  const handleDeleteTopic = async (name: string) => {
    if (!window.confirm(`¿Eliminar el tópico Kafka '${name}'?`)) return;
    setError('');
    setSuccess('');
    try {
      await deleteKafkaTopic(name);
      setSuccess(`Tópico Kafka '${name}' eliminado.`);
      await loadKafkaData();
    } catch (err: unknown) {
      setError(extractError(err, `Error al eliminar tópico '${name}'.`));
    }
  };

  // ==================== RABBITMQ HANDLERS ====================

  const handleCreateQueue = async (e: FormEvent) => {
    e.preventDefault();
    setError('');
    setSuccess('');
    try {
      await createRabbitQueue({
        queueName: newQueueName.trim(),
        createDlq: newQueueCreateDlq,
        exchangeName: newQueueExchange.trim() || undefined,
        routingKey: newQueueRoutingKey.trim() || undefined,
      });
      setSuccess(
        `Cola '${newQueueName.trim()}' creada${newQueueCreateDlq ? ' con DLQ vinculada' : ''}.`
      );
      setNewQueueName('');
      setNewQueueRoutingKey('');
      await loadRabbitData();
    } catch (err: unknown) {
      setError(extractError(err, 'Error al crear la cola en RabbitMQ.'));
    }
  };

  const handleDeleteQueue = async (name: string, deleteDlq: boolean) => {
    const label = deleteDlq ? `'${name}' y su DLQ` : `'${name}'`;
    if (!window.confirm(`¿Eliminar la cola RabbitMQ ${label}?`)) return;
    setError('');
    setSuccess('');
    try {
      await deleteRabbitQueue(name, deleteDlq);
      setSuccess(`Cola ${label} eliminada.`);
      await loadRabbitData();
    } catch (err: unknown) {
      setError(extractError(err, `Error al eliminar la cola '${name}'.`));
    }
  };

  const handleCreateExchange = async (e: FormEvent) => {
    e.preventDefault();
    setError('');
    setSuccess('');
    try {
      await createRabbitExchange({
        name: newExchangeName.trim(),
        type: newExchangeType,
        durable: true,
      });
      setSuccess(`Exchange '${newExchangeName.trim()}' (${newExchangeType}) creado.`);
      setNewExchangeName('');
      await loadRabbitData();
    } catch (err: unknown) {
      setError(extractError(err, 'Error al crear el exchange.'));
    }
  };

  const handleDeleteExchange = async (name: string) => {
    if (!window.confirm(`¿Eliminar el exchange '${name}'?`)) return;
    setError('');
    setSuccess('');
    try {
      await deleteRabbitExchange(name);
      setSuccess(`Exchange '${name}' eliminado.`);
      await loadRabbitData();
    } catch (err: unknown) {
      setError(extractError(err, `Error al eliminar exchange '${name}'.`));
    }
  };

  const handleCreateBinding = async (e: FormEvent) => {
    e.preventDefault();
    setError('');
    setSuccess('');
    try {
      await createRabbitBinding({
        queueName: bindingQueue.trim(),
        exchangeName: bindingExchange.trim(),
        routingKey: bindingRoutingKey.trim(),
      });
      setSuccess(`Binding creado: ${bindingExchange} -> ${bindingQueue} [${bindingRoutingKey}]`);
      setBindingQueue('');
      setBindingRoutingKey('');
      await loadRabbitData();
    } catch (err: unknown) {
      setError(extractError(err, 'Error al crear el binding.'));
    }
  };

  return (
    <div className="container my-4">
      <div className="d-flex flex-wrap justify-content-between align-items-center mb-4 gap-2">
        <div>
          <h2 className="fw-bold text-primary mb-0">Administración Streaming (Kafka &amp; RabbitMQ)</h2>
          <small className="text-muted">
            Gestión programática en tiempo real mediante Kafka AdminClient y RabbitMQ AmqpAdmin
          </small>
        </div>
        <div className="d-flex gap-2">
          <a
            href="http://localhost:8090"
            target="_blank"
            rel="noreferrer"
            className="btn btn-sm btn-outline-secondary"
          >
            Abrir Kafka-UI (:8090)
          </a>
          <a
            href="http://localhost:15672"
            target="_blank"
            rel="noreferrer"
            className="btn btn-sm btn-outline-secondary"
          >
            Abrir RabbitMQ UI (:15672)
          </a>
        </div>
      </div>

      {/* Selector Kafka vs RabbitMQ */}
      <ul className="nav nav-pills mb-4">
        <li className="nav-item">
          <button
            type="button"
            className={`nav-link ${subTab === 'kafka' ? 'active' : ''}`}
            onClick={() => {
              setError('');
              setSuccess('');
              setSubTab('kafka');
            }}
          >
            Apache Kafka (Tópicos &amp; Consumer Groups)
          </button>
        </li>
        <li className="nav-item ms-2">
          <button
            type="button"
            className={`nav-link ${subTab === 'rabbit' ? 'active' : ''}`}
            onClick={() => {
              setError('');
              setSuccess('');
              setSubTab('rabbit');
            }}
          >
            RabbitMQ (Colas, DLQ, Exchanges &amp; Bindings)
          </button>
        </li>
      </ul>

      {error && <div className="alert alert-danger">{error}</div>}
      {success && <div className="alert alert-success">{success}</div>}

      {subTab === 'kafka' ? (
        <div className="d-flex flex-column gap-4">
          {/* Crear Tópico Kafka */}
          <div className="card shadow-sm border-0">
            <div className="card-header bg-primary text-white">
              <h5 className="mb-0">Crear Tópico Kafka</h5>
            </div>
            <div className="card-body">
              <form onSubmit={handleCreateTopic} className="row g-3 align-items-end">
                <div className="col-md-4">
                  <label className="form-label fw-semibold">Nombre del Tópico</label>
                  <input
                    type="text"
                    className="form-control"
                    placeholder="hospital.clinical.alerts"
                    value={newTopicName}
                    onChange={(e) => setNewTopicName(e.target.value)}
                    required
                  />
                </div>
                <div className="col-md-2">
                  <label className="form-label fw-semibold">Particiones</label>
                  <input
                    type="number"
                    min={1}
                    className="form-control"
                    value={newTopicPartitions}
                    onChange={(e) => setNewTopicPartitions(Number(e.target.value))}
                    required
                  />
                </div>
                <div className="col-md-2">
                  <label className="form-label fw-semibold">Réplicas</label>
                  <input
                    type="number"
                    min={1}
                    className="form-control"
                    value={newTopicReplication}
                    onChange={(e) => setNewTopicReplication(Number(e.target.value))}
                    required
                  />
                </div>
                <div className="col-md-2">
                  <label className="form-label fw-semibold">retention.ms</label>
                  <input
                    type="number"
                    min={60000}
                    className="form-control"
                    value={newTopicRetentionMs}
                    onChange={(e) => setNewTopicRetentionMs(Number(e.target.value))}
                  />
                </div>
                <div className="col-md-2">
                  <label className="form-label fw-semibold">cleanup.policy</label>
                  <select
                    className="form-select"
                    value={newTopicCleanup}
                    onChange={(e) => setNewTopicCleanup(e.target.value)}
                  >
                    <option value="delete">delete</option>
                    <option value="compact">compact</option>
                  </select>
                </div>
                <div className="col-12">
                  <button type="submit" className="btn btn-success">
                    Crear Tópico
                  </button>
                </div>
              </form>
            </div>
          </div>

          {/* Listado de Tópicos */}
          <div className="card shadow-sm border-0">
            <div className="card-header bg-dark text-white d-flex justify-content-between align-items-center">
              <h5 className="mb-0">Tópicos Kafka ({topics.length})</h5>
              <button className="btn btn-sm btn-outline-light" onClick={loadKafkaData} disabled={loading}>
                Refrescar
              </button>
            </div>
            <div className="card-body p-0">
              <div className="table-responsive">
                <table className="table table-hover align-middle mb-0">
                  <thead className="table-light">
                    <tr>
                      <th>Tópico</th>
                      <th>Particiones</th>
                      <th>Réplicas</th>
                      <th>retention.ms</th>
                      <th>cleanup.policy</th>
                      <th className="text-center">Acciones</th>
                    </tr>
                  </thead>
                  <tbody>
                    {loading ? (
                      <tr>
                        <td colSpan={6} className="text-center py-4">
                          <div className="spinner-border text-primary" role="status"></div>
                        </td>
                      </tr>
                    ) : topics.length === 0 ? (
                      <tr>
                        <td colSpan={6} className="text-center text-muted py-4">
                          No hay tópicos visibles en el clúster Kafka local.
                        </td>
                      </tr>
                    ) : (
                      topics.map((topic) => (
                        <tr key={topic.name}>
                          <td>
                            <code>{topic.name}</code>
                          </td>
                          <td>
                            {editingTopic === topic.name ? (
                              <input
                                type="number"
                                min={topic.partitionsCount}
                                className="form-control form-control-sm"
                                style={{ width: '90px' }}
                                value={editPartitions}
                                onChange={(e) => setEditPartitions(e.target.value)}
                              />
                            ) : (
                              <span className="badge bg-info text-dark">{topic.partitionsCount}</span>
                            )}
                          </td>
                          <td>{topic.replicationFactor}</td>
                          <td>
                            {editingTopic === topic.name ? (
                              <input
                                type="number"
                                className="form-control form-control-sm"
                                style={{ width: '150px' }}
                                value={editRetentionMs}
                                onChange={(e) => setEditRetentionMs(e.target.value)}
                              />
                            ) : (
                              topic.configs['retention.ms'] || 'default'
                            )}
                          </td>
                          <td>
                            <span className="badge bg-secondary">
                              {topic.configs['cleanup.policy'] || 'delete'}
                            </span>
                          </td>
                          <td className="text-center">
                            {editingTopic === topic.name ? (
                              <div className="d-flex justify-content-center gap-1">
                                <button
                                  className="btn btn-sm btn-success"
                                  onClick={() => handleSaveTopicConfig(topic.name)}
                                >
                                  Guardar
                                </button>
                                <button
                                  className="btn btn-sm btn-secondary"
                                  onClick={() => setEditingTopic(null)}
                                >
                                  Cancelar
                                </button>
                              </div>
                            ) : (
                              <div className="d-flex justify-content-center gap-2">
                                <button
                                  className="btn btn-sm btn-outline-primary"
                                  onClick={() => handleStartEditTopic(topic)}
                                >
                                  Configurar
                                </button>
                                <button
                                  className="btn btn-sm btn-outline-danger"
                                  onClick={() => handleDeleteTopic(topic.name)}
                                >
                                  Eliminar
                                </button>
                              </div>
                            )}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            </div>
          </div>

          {/* Consumer Groups */}
          <div className="card shadow-sm border-0">
            <div className="card-header bg-dark text-white d-flex justify-content-between align-items-center">
              <h5 className="mb-0">Consumer Groups Activos ({consumerGroups.length})</h5>
              <button className="btn btn-sm btn-outline-light" onClick={loadKafkaData} disabled={loading}>
                Refrescar
              </button>
            </div>
            <div className="card-body p-0">
              <div className="table-responsive">
                <table className="table table-hover align-middle mb-0">
                  <thead className="table-light">
                    <tr>
                      <th>Group ID</th>
                      <th>Estado</th>
                      <th>Coordinador</th>
                      <th>Miembros</th>
                      <th>Offsets &amp; Lag</th>
                    </tr>
                  </thead>
                  <tbody>
                    {consumerGroups.length === 0 ? (
                      <tr>
                        <td colSpan={5} className="text-center text-muted py-4">
                          No hay Consumer Groups registrados aún.
                        </td>
                      </tr>
                    ) : (
                      consumerGroups.map((group) => (
                        <tr key={group.groupId}>
                          <td>
                            <code>{group.groupId}</code>
                          </td>
                          <td>
                            <span
                              className={`badge ${
                                group.state === 'STABLE' ? 'bg-success' : 'bg-warning text-dark'
                              }`}
                            >
                              {group.state}
                            </span>
                          </td>
                          <td>{group.coordinator}</td>
                          <td>{group.memberCount}</td>
                          <td>
                            {group.offsets.length === 0 ? (
                              <span className="text-muted small">Sin offsets comprometidos aún</span>
                            ) : (
                              <div className="d-flex flex-column gap-1 small">
                                {group.offsets.map((off) => (
                                  <span key={`${off.topic}-${off.partition}`}>
                                    <code>
                                      {off.topic}[{off.partition}]
                                    </code>{' '}
                                    offset={off.currentOffset} / end={off.logEndOffset}{' '}
                                    <span
                                      className={`badge ${
                                        off.lag === 0 ? 'bg-success' : 'bg-danger'
                                      }`}
                                    >
                                      lag: {off.lag}
                                    </span>
                                  </span>
                                ))}
                              </div>
                            )}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
        </div>
      ) : (
        <div className="d-flex flex-column gap-4">
          {/* Crear Cola RabbitMQ */}
          <div className="card shadow-sm border-0">
            <div className="card-header bg-primary text-white">
              <h5 className="mb-0">Crear Cola RabbitMQ (con DLQ opcional)</h5>
            </div>
            <div className="card-body">
              <form onSubmit={handleCreateQueue} className="row g-3 align-items-end">
                <div className="col-md-4">
                  <label className="form-label fw-semibold">Nombre de la Cola</label>
                  <input
                    type="text"
                    className="form-control"
                    placeholder="hospital.appointments.queue"
                    value={newQueueName}
                    onChange={(e) => setNewQueueName(e.target.value)}
                    required
                  />
                </div>
                <div className="col-md-3">
                  <label className="form-label fw-semibold">Exchange</label>
                  <input
                    type="text"
                    className="form-control"
                    value={newQueueExchange}
                    onChange={(e) => setNewQueueExchange(e.target.value)}
                  />
                </div>
                <div className="col-md-3">
                  <label className="form-label fw-semibold">Routing Key</label>
                  <input
                    type="text"
                    className="form-control"
                    placeholder="routing.appointments"
                    value={newQueueRoutingKey}
                    onChange={(e) => setNewQueueRoutingKey(e.target.value)}
                  />
                </div>
                <div className="col-md-2">
                  <div className="form-check mb-2">
                    <input
                      id="create-dlq-check"
                      type="checkbox"
                      className="form-check-input"
                      checked={newQueueCreateDlq}
                      onChange={(e) => setNewQueueCreateDlq(e.target.checked)}
                    />
                    <label className="form-check-label" htmlFor="create-dlq-check">
                      Crear DLQ
                    </label>
                  </div>
                </div>
                <div className="col-12">
                  <button type="submit" className="btn btn-success">
                    Crear Cola
                  </button>
                </div>
              </form>
            </div>
          </div>

          {/* Listado de Colas RabbitMQ */}
          <div className="card shadow-sm border-0">
            <div className="card-header bg-dark text-white d-flex justify-content-between align-items-center">
              <h5 className="mb-0">Colas RabbitMQ ({queues.length})</h5>
              <button className="btn btn-sm btn-outline-light" onClick={loadRabbitData} disabled={loading}>
                Refrescar
              </button>
            </div>
            <div className="card-body p-0">
              <div className="table-responsive">
                <table className="table table-hover align-middle mb-0">
                  <thead className="table-light">
                    <tr>
                      <th>Cola</th>
                      <th>Mensajes</th>
                      <th>Consumidores</th>
                      <th>DLQ / Dead Letter</th>
                      <th className="text-center">Acciones</th>
                    </tr>
                  </thead>
                  <tbody>
                    {loading ? (
                      <tr>
                        <td colSpan={5} className="text-center py-4">
                          <div className="spinner-border text-primary" role="status"></div>
                        </td>
                      </tr>
                    ) : queues.length === 0 ? (
                      <tr>
                        <td colSpan={5} className="text-center text-muted py-4">
                          No se encontraron colas en RabbitMQ local.
                        </td>
                      </tr>
                    ) : (
                      queues.map((q) => (
                        <tr key={q.name}>
                          <td>
                            <code>{q.name}</code>
                          </td>
                          <td>
                            <span className="badge bg-info text-dark">{q.messageCount}</span>
                          </td>
                          <td>{q.consumerCount}</td>
                          <td>
                            {q.dlqName ? (
                              <code>{q.dlqName}</code>
                            ) : (
                              <span className="text-muted small">Sin DLQ configurada</span>
                            )}
                          </td>
                          <td className="text-center">
                            <div className="d-flex justify-content-center gap-2">
                              <button
                                className="btn btn-sm btn-outline-danger"
                                onClick={() => handleDeleteQueue(q.name, false)}
                              >
                                Eliminar
                              </button>
                              {!q.name.endsWith('.dlq') && (
                                <button
                                  className="btn btn-sm btn-danger"
                                  onClick={() => handleDeleteQueue(q.name, true)}
                                >
                                  Eliminar + DLQ
                                </button>
                              )}
                            </div>
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            </div>
          </div>

          {/* Exchanges y Bindings */}
          <div className="row g-4">
            <div className="col-lg-6">
              <div className="card shadow-sm border-0 h-100">
                <div className="card-header bg-secondary text-white">
                  <h5 className="mb-0">Exchanges RabbitMQ</h5>
                </div>
                <div className="card-body">
                  <form onSubmit={handleCreateExchange} className="row g-2 mb-3">
                    <div className="col-6">
                      <input
                        type="text"
                        className="form-control"
                        placeholder="hospital.events.exchange"
                        value={newExchangeName}
                        onChange={(e) => setNewExchangeName(e.target.value)}
                        required
                      />
                    </div>
                    <div className="col-3">
                      <select
                        className="form-select"
                        value={newExchangeType}
                        onChange={(e) =>
                          setNewExchangeType(e.target.value as 'direct' | 'topic' | 'fanout' | 'headers')
                        }
                      >
                        <option value="direct">direct</option>
                        <option value="topic">topic</option>
                        <option value="fanout">fanout</option>
                        <option value="headers">headers</option>
                      </select>
                    </div>
                    <div className="col-3">
                      <button type="submit" className="btn btn-success w-100">
                        Crear
                      </button>
                    </div>
                  </form>

                  <ul className="list-group list-group-flush">
                    {exchanges.map((ex) => (
                      <li
                        key={ex.name}
                        className="list-group-item d-flex justify-content-between align-items-center px-0"
                      >
                        <div>
                          <code>{ex.name}</code>{' '}
                          <span className="badge bg-light text-dark border">{ex.type}</span>
                        </div>
                        <button
                          className="btn btn-sm btn-outline-danger"
                          onClick={() => handleDeleteExchange(ex.name)}
                        >
                          Eliminar
                        </button>
                      </li>
                    ))}
                  </ul>
                </div>
              </div>
            </div>

            <div className="col-lg-6">
              <div className="card shadow-sm border-0 h-100">
                <div className="card-header bg-secondary text-white">
                  <h5 className="mb-0">Crear Binding (Exchange → Cola)</h5>
                </div>
                <div className="card-body">
                  <form onSubmit={handleCreateBinding} className="d-flex flex-column gap-3">
                    <div>
                      <label className="form-label fw-semibold">Exchange</label>
                      <input
                        type="text"
                        className="form-control"
                        value={bindingExchange}
                        onChange={(e) => setBindingExchange(e.target.value)}
                        required
                      />
                    </div>
                    <div>
                      <label className="form-label fw-semibold">Cola Destino</label>
                      <input
                        type="text"
                        className="form-control"
                        placeholder="hospital.notifications.queue"
                        value={bindingQueue}
                        onChange={(e) => setBindingQueue(e.target.value)}
                        required
                      />
                    </div>
                    <div>
                      <label className="form-label fw-semibold">Routing Key</label>
                      <input
                        type="text"
                        className="form-control"
                        placeholder="routing.custom"
                        value={bindingRoutingKey}
                        onChange={(e) => setBindingRoutingKey(e.target.value)}
                      />
                    </div>
                    <button type="submit" className="btn btn-primary">
                      Enlazar Cola y Exchange
                    </button>
                  </form>
                </div>
              </div>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
