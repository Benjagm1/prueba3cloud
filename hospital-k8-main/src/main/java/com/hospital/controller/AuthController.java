package com.hospital.controller;

import com.hospital.dto.ApiResponseDTO;
import com.hospital.dto.AuthRequestDTO;
import com.hospital.dto.AuthResponseDTO;
import com.hospital.service.AuthService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/auth")
@Tag(name = "Autenticación Local", description = "Emisión y validación offline de tokens JWT (HMAC-SHA256)")
public class AuthController {

    private final AuthService authService;

    public AuthController(AuthService authService) {
        this.authService = authService;
    }

    @PostMapping("/login")
    @Operation(summary = "Iniciar sesión local", description = "Valida credenciales locales (ej. admin@hospital.cl / admin123) y retorna un JWT HS256")
    public ResponseEntity<ApiResponseDTO<AuthResponseDTO>> login(@Valid @RequestBody AuthRequestDTO request) {
        try {
            AuthResponseDTO authResponse = authService.authenticate(request);
            return ResponseEntity.ok(new ApiResponseDTO<>(
                    true,
                    HttpStatus.OK.value(),
                    "Autenticación local exitosa",
                    authResponse,
                    1L
            ));
        } catch (BadCredentialsException ex) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(new ApiResponseDTO<>(
                            false,
                            HttpStatus.UNAUTHORIZED.value(),
                            ex.getMessage(),
                            null,
                            0L
                    ));
        }
    }

    @GetMapping("/me")
    @Operation(summary = "Consultar sesión actual", description = "Retorna el usuario y roles extraídos del JWT local")
    public ResponseEntity<ApiResponseDTO<Map<String, Object>>> me(Authentication authentication) {
        if (authentication == null || !authentication.isAuthenticated()) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(new ApiResponseDTO<>(false, HttpStatus.UNAUTHORIZED.value(), "No autenticado", null, 0L));
        }

        Map<String, Object> profile = Map.of(
                "email", authentication.getName(),
                "roles", authentication.getAuthorities().stream()
                        .map(GrantedAuthority::getAuthority)
                        .toList()
        );

        return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(), "Sesión activa", profile, 1L));
    }
}
