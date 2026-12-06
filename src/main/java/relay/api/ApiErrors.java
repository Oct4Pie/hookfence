package relay.api;

import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = RelayApi.class)
public class ApiErrors {
    @ExceptionHandler(OptimisticLockingFailureException.class)
    ProblemDetail endpointChanged() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "Endpoint changed concurrently. Reload and retry.");
    }
}
