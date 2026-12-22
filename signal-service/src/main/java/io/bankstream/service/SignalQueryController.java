package io.bankstream.service;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Signal;
import io.bankstream.oracle.OracleSignalStore;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1")
@ConditionalOnProperty(name = "signals.api.enabled", havingValue = "true", matchIfMissing = true)
final class SignalQueryController {
    private static final Logger LOG = LogManager.getLogger(SignalQueryController.class);
    private static final int MAX_RESULTS = 200;
    private static final long DEFAULT_LOOKBACK_MS = Duration.ofHours(24).toMillis();
    private static final long MAX_LOOKBACK_MS = Duration.ofDays(7).toMillis();

    private final OracleSignalStore store;

    SignalQueryController(OracleSignalStore store) {
        this.store = store;
    }

    @GetMapping("/customers/{customerId}/profile")
    ResponseEntity<OracleSignalStore.CustomerProfile> profile(@PathVariable("customerId") String id)
            throws SQLException {
        return ResponseEntity.of(store.customerProfile(identifier(id, 160)));
    }

    @GetMapping("/entities/{subjectId}/features")
    List<Signal> features(@PathVariable("subjectId") String subjectId,
                          @RequestParam(name = "limit", defaultValue = "50") int limit) throws SQLException {
        return store.findFeatures(identifier(subjectId, 160), boundedLimit(limit));
    }

    @GetMapping("/entities/{subjectId}/signals")
    List<Signal> signals(@PathVariable("subjectId") String subjectId,
                         @RequestParam(name = "limit", defaultValue = "50") int limit) throws SQLException {
        return store.findSignals(identifier(subjectId, 160), boundedLimit(limit));
    }

    @GetMapping("/signals/{signalId}")
    ResponseEntity<Signal> signal(@PathVariable("signalId") String signalId) throws SQLException {
        return ResponseEntity.of(store.findSignal(identifier(signalId, 256)));
    }

    @GetMapping("/entities/{subjectId}/neighborhood")
    Neighborhood neighborhood(@PathVariable("subjectId") String subjectId,
                              @RequestParam(name = "from", required = false) Long from,
                              @RequestParam(name = "asOf", required = false) Long asOf,
                              @RequestParam(name = "limit", defaultValue = "50") int limit) throws SQLException {
        String root = identifier(subjectId, 160);
        int queryLimit = boundedLimit(limit);
        long end = asOf == null ? System.currentTimeMillis() : asOf;
        long start = from == null ? Math.max(0, end - DEFAULT_LOOKBACK_MS) : from;
        if (start < 0 || end <= start || end - start > MAX_LOOKBACK_MS) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a positive window of at most seven days");
        }
        List<GraphEdge> edges = store.neighborhood(root, start, end, queryLimit);
        return new Neighborhood(root, start, end, edges.size() == queryLimit, edges);
    }

    @ExceptionHandler(SQLException.class)
    ProblemDetail unavailable(SQLException failure) {
        LOG.warn("Oracle read failed errorCode={}", failure.getErrorCode());
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "Signal storage is unavailable");
    }

    private static String identifier(String value, int maxLength) {
        if (value.isBlank() || value.length() > maxLength || value.codePoints().anyMatch(Character::isISOControl)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid token");
        }
        return value;
    }

    private static int boundedLimit(int limit) {
        if (limit < 1 || limit > MAX_RESULTS) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Limit must be between 1 and 200");
        }
        return limit;
    }

    record Neighborhood(String subjectId, long from, long asOf, boolean limitReached, List<GraphEdge> edges) {}
}
