package com.hospital.service;

import com.hospital.dto.AuthRequestDTO;
import com.hospital.dto.AuthResponseDTO;
import com.hospital.security.JwtService;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

/**
 * Servicio de autenticación local offline con usuarios de prueba encriptados con BCrypt.
 */
@Service
public class AuthService {

    private record LocalUser(String email, String passwordHash, String fullName, List<String> roles) {}

    private final JwtService jwtService;
    private final PasswordEncoder passwordEncoder;
    private final Map<String, LocalUser> localUsers;

    public AuthService(JwtService jwtService, PasswordEncoder passwordEncoder) {
        this.jwtService = jwtService;
        this.passwordEncoder = passwordEncoder;
        this.localUsers = Map.of(
                "admin@hospital.cl", new LocalUser(
                        "admin@hospital.cl",
                        passwordEncoder.encode("admin123"),
                        "Administrador Hospital",
                        List.of("ADMIN", "USER")
                ),
                "medico@hospital.cl", new LocalUser(
                        "medico@hospital.cl",
                        passwordEncoder.encode("medico123"),
                        "Médico Clínico",
                        List.of("DOCTOR", "USER")
                )
        );
    }

    public AuthResponseDTO authenticate(AuthRequestDTO request) {
        String normalizedEmail = request.email().trim().toLowerCase();
        LocalUser user = localUsers.get(normalizedEmail);

        if (user == null || !passwordEncoder.matches(request.password(), user.passwordHash())) {
            throw new BadCredentialsException("Credenciales inválidas. Verifique email y contraseña.");
        }

        String token = jwtService.generateToken(user.email(), user.fullName(), user.roles());
        return new AuthResponseDTO(
                token,
                "Bearer",
                jwtService.getExpirationMs(),
                user.email(),
                user.fullName(),
                user.roles()
        );
    }
}
