package io.github.jvbgomes.hookrelay.signing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Base64;
import org.junit.jupiter.api.Test;

class WebhookSignerTest {

    @Test
    void matchesStandardWebhooksTestVector() {
        // Public test vector from the Standard Webhooks specification (not a real secret).
        String signature = WebhookSigner.sign(
                "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
                "msg_p5jXN8AQM9LWM0D4loKWxJek",
                1614265330L,
                "{\"test\": 2432232314}");

        assertThat(signature).isEqualTo("v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
    }

    @Test
    void generatedSecretsAreUniqueAnd32Bytes() {
        String first = WebhookSigner.generateSecret();
        String second = WebhookSigner.generateSecret();

        assertThat(first).startsWith("whsec_");
        assertThat(Base64.getDecoder().decode(first.substring("whsec_".length()))).hasSize(32);
        assertThat(first).isNotEqualTo(second);
    }

    @Test
    void rejectsSecretWithoutPrefix() {
        assertThatThrownBy(() -> WebhookSigner.sign("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "id", 1L, "{}"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
