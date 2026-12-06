package relay.api;

import java.sql.SQLException;
import java.util.Set;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = RelayApi.class)
public class ApiErrors {
    // PostgreSQL cannot store some valid JSON values, including NUL and out-of-range numeric values.
    private static final Set<String> UNSUPPORTED_VALUES = Set.of("22003", "22021", "22P05");

    @ExceptionHandler(DataIntegrityViolationException.class)
    ProblemDetail unsupportedValue(DataIntegrityViolationException exception) {
        if (exception.getMostSpecificCause() instanceof SQLException sql
                && sql.getSQLState() != null && UNSUPPORTED_VALUES.contains(sql.getSQLState())) {
            return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                    "A value cannot be represented as PostgreSQL text or JSON");
        }
        throw exception;
    }

    @ExceptionHandler(OptimisticLockingFailureException.class)
    ProblemDetail endpointChanged() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "Endpoint changed concurrently. Reload and retry.");
    }
}
