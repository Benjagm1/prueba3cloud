import React, { useState } from 'react';
import type { FormEvent } from 'react';
import axios from 'axios';
import { loginLocal } from '../services/authService';
import type { AuthUser } from '../types/auth';

interface LoginFormProps {
  onLoginSuccess: (user: AuthUser) => void;
}

export const LoginForm: React.FC<LoginFormProps> = ({ onLoginSuccess }) => {
  const [email, setEmail] = useState<string>('admin@hospital.cl');
  const [password, setPassword] = useState<string>('admin123');
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<string>('');

  const handleSubmit = async (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    setError('');
    setLoading(true);

    try {
      const response = await loginLocal({ email, password });
      onLoginSuccess({
        email: response.email,
        fullName: response.fullName,
        roles: response.roles,
      });
    } catch (err: unknown) {
      if (axios.isAxiosError(err)) {
        const msg = (err.response?.data as { message?: string } | undefined)?.message;
        setError(msg || 'No se pudo conectar con el backend local en http://localhost:8080.');
      } else {
        setError('Error inesperado al iniciar sesión.');
      }
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="container py-5">
      <div className="card shadow border-0 mx-auto" style={{ maxWidth: '460px' }}>
        <div className="card-header bg-primary text-white text-center py-3">
          <h4 className="mb-0">Sistema Hospitalario Local</h4>
          <small className="opacity-75">Autenticación JWT Offline (HMAC-SHA256)</small>
        </div>
        <div className="card-body p-4">
          {error && <div className="alert alert-danger">{error}</div>}

          <form onSubmit={handleSubmit}>
            <div className="mb-3">
              <label className="form-label fw-semibold" htmlFor="login-email">
                Correo Electrónico
              </label>
              <input
                id="login-email"
                type="email"
                className="form-control"
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                placeholder="admin@hospital.cl"
                required
              />
            </div>

            <div className="mb-3">
              <label className="form-label fw-semibold" htmlFor="login-password">
                Contraseña
              </label>
              <input
                id="login-password"
                type="password"
                className="form-control"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                placeholder="********"
                required
              />
            </div>

            <button type="submit" className="btn btn-primary w-100 py-2 fw-semibold" disabled={loading}>
              {loading ? 'Validando credenciales...' : 'Iniciar Sesión Local'}
            </button>
          </form>

          <hr className="my-4" />
          <div className="small text-muted">
            <p className="mb-1 fw-semibold">Credenciales de prueba locales:</p>
            <div className="d-flex flex-column gap-1">
              <span>
                Admin: <code>admin@hospital.cl</code> / <code>admin123</code>
              </span>
              <span>
                Médico: <code>medico@hospital.cl</code> / <code>medico123</code>
              </span>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};
