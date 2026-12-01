package com.hospital.dto;

import java.util.List;

public record AuthResponseDTO(
        String token,
        String tokenType,
        long expiresInMs,
        String email,
        String fullName,
        List<String> roles
) {}
