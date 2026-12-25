package com.wallet.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.UUID;

@RestController
public class TransferController {

    public record TransferRequest(
            @JsonProperty("idempotency_key") @NotBlank String idempotencyKey,
            @Min(1) long from,
            @Min(1) long to,
            @Min(1) long amount) {}   // smallest currency unit (paisa), never decimals

    private final TransferService service;
    private final StringRedisTemplate redis;

    public TransferController(TransferService service, StringRedisTemplate redis) {
        this.service = service;
        this.redis = redis;
    }

    @PostMapping("/transfers")
    public ResponseEntity<Map<String, Object>> create(@Valid @RequestBody TransferRequest r) {
        if (r.from() == r.to()) {
            return ResponseEntity.badRequest().body(Map.of("error", "from and to must differ"));
        }
        TransferService.Accepted a = service.submit(r.idempotencyKey(), r.from(), r.to(), r.amount());
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .header("Idempotent-Replay", Boolean.toString(a.replay()))
                .body(Map.of("txn_id", a.txnId().toString(), "status", "ACCEPTED"));
    }

    @GetMapping("/transfers/{txnId}")
    public ResponseEntity<Map<String, Object>> status(@PathVariable UUID txnId) {
        String v = redis.opsForValue().get(StatusProjector.statusKey(txnId));
        if (v == null) return ResponseEntity.notFound().build();
        String[] parts = v.split(":", 2);
        return ResponseEntity.ok(parts.length == 2
                ? Map.of("txn_id", txnId.toString(), "status", parts[0], "detail", parts[1])
                : Map.of("txn_id", txnId.toString(), "status", parts[0]));
    }

    @ExceptionHandler(CommandPublisher.PublishException.class)
    public ResponseEntity<Map<String, Object>> publishFailed() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("error", "temporarily unavailable, retry with the same idempotency key"));
    }
}
