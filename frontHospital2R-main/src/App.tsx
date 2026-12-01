import { useState } from 'react';
import { LoginForm } from './components/LoginForm';
import { PatientApp } from './components/PatientApp';
import { StreamingAdminPanel } from './components/StreamingAdminPanel';
import { getStoredToken, getStoredUser, logoutLocal } from './services/authService';
import type { AuthUser } from './types/auth';

type ActiveView = 'patients' | 'streaming';

function App() {
  const [user, setUser] = useState<AuthUser | null>(() => {
    return getStoredToken() ? getStoredUser() : null;
  });
  const [activeView, setActiveView] = useState<ActiveView>('patients');

  const handleLoginSuccess = (authenticatedUser: AuthUser) => {
    setUser(authenticatedUser);
  };

  const handleSignOut = () => {
    logoutLocal();
    setUser(null);
    setActiveView('patients');
  };

  if (!user) {
    return <LoginForm onLoginSuccess={handleLoginSuccess} />;
  }

  return (
    <div className="min-vh-100 bg-light">
      <header className="navbar navbar-expand-lg navbar-dark bg-dark px-4 shadow-sm">
        <span className="navbar-brand fw-bold">Sistema Hospitalario Local</span>

        <div className="navbar-nav me-auto d-flex flex-row gap-2 ms-3">
          <button
            type="button"
            className={`btn btn-sm ${activeView === 'patients' ? 'btn-primary' : 'btn-outline-light'}`}
            onClick={() => setActiveView('patients')}
          >
            Pacientes (CRUD)
          </button>
          <button
            type="button"
            className={`btn btn-sm ${activeView === 'streaming' ? 'btn-primary' : 'btn-outline-light'}`}
            onClick={() => setActiveView('streaming')}
          >
            Administración Streaming (Kafka &amp; RabbitMQ)
          </button>
        </div>

        <div className="d-flex align-items-center gap-3">
          <span className="text-light small">
            <strong>{user.fullName}</strong> ({user.email})
          </span>
          <button type="button" className="btn btn-outline-light btn-sm" onClick={handleSignOut}>
            Cerrar sesión
          </button>
        </div>
      </header>

      <main className="pb-5">
        {activeView === 'patients' ? <PatientApp /> : <StreamingAdminPanel />}
      </main>
    </div>
  );
}

export default App;
