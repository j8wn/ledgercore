package io.ledgercore;

import org.springframework.http.HttpStatus;

class ApiError extends RuntimeException {
    final HttpStatus status;
    final String code;

    ApiError(HttpStatus status, String code) {
        super(code);
        this.status = status;
        this.code = code;
    }

    static ApiError bad(String code) { return new ApiError(HttpStatus.BAD_REQUEST, code); }
    static ApiError conflict(String code) { return new ApiError(HttpStatus.CONFLICT, code); }
    static ApiError notFound(String code) { return new ApiError(HttpStatus.NOT_FOUND, code); }
    static ApiError forbidden() { return new ApiError(HttpStatus.FORBIDDEN, "FORBIDDEN"); }
}
