package relay.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Validator;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;
import relay.store.Events;

@Component
@ConditionalOnProperty(name = "relay.kafka-enabled", havingValue = "true")
public class KafkaIngest {
    private final ObjectMapper mapper;
    private final Events events;
    private final Validator validator;

    public KafkaIngest(ObjectMapper mapper, Events events, Validator validator) {
        this.mapper = mapper;
        this.events = events;
        this.validator = validator;
    }

    public record Message(@NotBlank @Size(max = 100) String tenant,
                          @NotBlank @Size(max = 200) String idempotencyKey,
                          @NotBlank @Size(max = 100) String eventType, @NotNull JsonNode payload) {}

    @KafkaListener(topics = "${relay.kafka-topic}")
    void ingest(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) throws Exception {
        Message message = mapper.readValue(record.value(), Message.class);
        if (message == null || !validator.validate(message).isEmpty()) {
            throw new IllegalArgumentException("Invalid Kafka event");
        }
        events.accept(message.tenant(), message.idempotencyKey(), message.eventType(), message.payload());
        // The transactional proxy commits before returning control here.
        acknowledgment.acknowledge();
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler() {
        var handler = new DefaultErrorHandler(new FixedBackOff(1_000, FixedBackOff.UNLIMITED_ATTEMPTS));
        // An invalid record blocks its partition until it is repaired or an operator advances its offset.
        handler.setClassifications(Map.of(), true);
        return handler;
    }
}
