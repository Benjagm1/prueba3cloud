import { apiClient, TOKEN_STORAGE_KEY, USER_STORAGE_KEY } from './api';
import type { ApiResponseDTO } from '../types/patient';
import type { AuthRequest, AuthResponse, AuthUser } from '../types/auth';

export const loginLocal = async (credentials: AuthRequest): Promise<AuthResponse> => {
  const response = await apiClient.post<ApiResponseDTO<AuthResponse>>('/api/auth/login', credentials);
  const authData = response.data.data;

  localStorage.setItem(TOKEN_STORAGE_KEY, authData.token);
  const user: AuthUser = {
    email: authData.email,
    fullName: authData.fullName,
    roles: authData.roles,
  };
  localStorage.setItem(USER_STORAGE_KEY, JSON.stringify(user));

  return authData;
};

export const logoutLocal = (): void => {
  localStorage.removeItem(TOKEN_STORAGE_KEY);
  localStorage.removeItem(USER_STORAGE_KEY);
};

export const getStoredToken = (): string | null => {
  return localStorage.getItem(TOKEN_STORAGE_KEY);
};

export const getStoredUser = (): AuthUser | null => {
  const raw = localStorage.getItem(USER_STORAGE_KEY);
  if (!raw) return null;
  try {
    return JSON.parse(raw) as AuthUser;
  } catch {
    return null;
  }
};
