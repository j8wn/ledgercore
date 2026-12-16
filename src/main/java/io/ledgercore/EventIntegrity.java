package io.ledgercore;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;

/** Authenticates serialized workflow records within the local worker trust boundary. */
@Component
@ConditionalOnExpression("'${lc.role}' != 'gateway' && '${lc.role}' != 'monitoring'")
final class EventIntegrity {
    static final String HEADER = "lc-signature";
    private final SecretKeySpec key;

    EventIntegrity(@Value("${lc.event-secret}") String secret) {
        byte[] bytes = secret.getBytes(StandardCharsets.UTF_8);
        if (bytes.length < 32) throw new IllegalArgumentException("LC_EVENT_SECRET must contain at least 32 bytes");
        key = new SecretKeySpec(bytes,"HmacSHA256");
    }

    byte[] sign(String topic, String partitionKey, String value) {
        try {
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(key);
            return Base64.getUrlEncoder().withoutPadding().encode(mac.doFinal(
                (topic+"\n"+partitionKey+"\n"+value).getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException error) {
            throw new IllegalStateException("Cannot authenticate workflow message",error);
        }
    }

    boolean verifies(String topic, String partitionKey, String value, Header signature) {
        return partitionKey != null && value != null && signature != null && signature.value() != null
            && MessageDigest.isEqual(sign(topic, partitionKey, value), signature.value());
    }
}
