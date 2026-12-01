export interface AuthRequest {
  email: string;
  password: string;
}

export interface AuthUser {
  email: string;
  fullName: string;
  roles: string[];
}

export interface AuthResponse extends AuthUser {
  token: string;
  tokenType: string;
  expiresInMs: number;
}
