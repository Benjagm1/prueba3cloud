import { apiClient } from './api';
import type { Patient, ApiResponseDTO } from '../types/patient';

const PATIENTS_ENDPOINT = '/api/v1/patients';

export const getPatients = async (): Promise<Patient[]> => {
  const response = await apiClient.get<ApiResponseDTO<Patient[]>>(PATIENTS_ENDPOINT);
  if (response.status === 204) return [];
  return response.data.data || [];
};

export const createPatient = async (patientData: Patient): Promise<Patient> => {
  const response = await apiClient.post<ApiResponseDTO<Patient>>(PATIENTS_ENDPOINT, patientData);
  return response.data.data;
};

export const updatePatient = async (id: number, patientData: Patient): Promise<Patient> => {
  const response = await apiClient.put<ApiResponseDTO<Patient>>(`${PATIENTS_ENDPOINT}/${id}`, patientData);
  return response.data.data;
};

export const deletePatient = async (id: number): Promise<void> => {
  await apiClient.delete<ApiResponseDTO<void>>(`${PATIENTS_ENDPOINT}/${id}`);
};
