package relay.api;

import com.fasterxml.jackson.databind.JsonMappingException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.validation.method.ParameterErrors;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;

@RestControllerAdvice(assignableTypes = RelayApi.class)
public class ApiErrors {
  // PostgreSQL cannot store some valid JSON values, including NUL and out-of-range numeric values.
  private static final Set<String> UNSUPPORTED_VALUES = Set.of("22003", "22021", "22P05");

  @ExceptionHandler(MethodArgumentNotValidException.class)
  ProblemDetail invalidBody(MethodArgumentNotValidException exception) {
    return badRequest(String.join("; ", fieldErrors(exception.getFieldErrors())));
  }

  @ExceptionHandler(HandlerMethodValidationException.class)
  ProblemDetail invalidParameters(HandlerMethodValidationException exception) {
    if (exception.isForReturnValue()) {
      throw exception;
    }
    List<String> details = new ArrayList<>();
    for (var result : exception.getParameterValidationResults()) {
      if (result instanceof ParameterErrors errors) {
        details.addAll(fieldErrors(errors.getFieldErrors()));
      } else {
        var parameter = result.getMethodParameter();
        var header = parameter.getParameterAnnotation(RequestHeader.class);
        String name = header == null ? parameter.getParameterName() : header.value();
        for (var error : result.getResolvableErrors()) {
          details.add(name + " " + error.getDefaultMessage());
        }
      }
    }
    return badRequest(String.join("; ", details));
  }

  @ExceptionHandler(MissingRequestHeaderException.class)
  ProblemDetail missingHeader(MissingRequestHeaderException exception) {
    return badRequest(exception.getHeaderName() + " header is required");
  }

  @ExceptionHandler(MethodArgumentTypeMismatchException.class)
  ProblemDetail invalidType(MethodArgumentTypeMismatchException exception) {
    return badRequest(exception.getName() + " has an invalid value");
  }

  @ExceptionHandler(HttpMessageNotReadableException.class)
  ProblemDetail unreadableBody(HttpMessageNotReadableException exception) {
    if (exception.getCause() instanceof JsonMappingException mapping
        && !mapping.getPath().isEmpty()) {
      String field = mapping.getPath().getFirst().getFieldName();
      if (field != null) {
        return badRequest(field + " has an invalid JSON value");
      }
    }
    return badRequest("body must contain valid JSON");
  }

  @ExceptionHandler(ResponseStatusException.class)
  ProblemDetail invalidRequest(ResponseStatusException exception) {
    if (exception.getStatusCode().value() == 400) {
      return exception.getBody();
    }
    throw exception;
  }

  @ExceptionHandler(DataIntegrityViolationException.class)
  ProblemDetail unsupportedValue(DataIntegrityViolationException exception) {
    if (exception.getMostSpecificCause() instanceof SQLException sql
        && sql.getSQLState() != null
        && UNSUPPORTED_VALUES.contains(sql.getSQLState())) {
      return badRequest("payload cannot be represented as PostgreSQL JSON");
    }
    throw exception;
  }

  @ExceptionHandler(OptimisticLockingFailureException.class)
  ProblemDetail endpointChanged() {
    return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "Endpoint changed concurrently");
  }

  private static List<String> fieldErrors(List<FieldError> errors) {
    return errors.stream()
        .map(error -> error.getField() + " " + error.getDefaultMessage())
        .toList();
  }

  private static ProblemDetail badRequest(String detail) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, detail);
  }
}
