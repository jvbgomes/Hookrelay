package io.github.jvbgomes.hookrelay.signing;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Signs webhook requests in the Standard Webhooks format (https://www.standardwebhooks.com).
 *
 * <p>The receiver recomputes {@code HMAC-SHA256(secret, id + "." + timestamp + "." + body)} with
 * the secret it was given, and accepts the request only if the result matches. Including the id and
 * the timestamp in the signed content stops an attacker from replaying an old body under a new id.
 */
public final class WebhookSigner {

    public static final String SECRET_PREFIX = "whsec_";
    private static final int SECRET_BYTES = 32;
    private static final SecureRandom RANDOM = new SecureRandom();

    private WebhookSigner() {}

    /** Returns the value of the {@code webhook-signature} header, e.g. {@code v1,<base64>}. */
    public static String sign(String secret, String msgId, long timestampSeconds, String body) {
        if (secret == null || !secret.startsWith(SECRET_PREFIX)) {
            throw new IllegalArgumentException("secret must start with " + SECRET_PREFIX);
        }
        byte[] key = Base64.getDecoder().decode(secret.substring(SECRET_PREFIX.length()));
        String signedContent = msgId + "." + timestampSeconds + "." + body;
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            byte[] digest = mac.doFinal(signedContent.getBytes(StandardCharsets.UTF_8));
            return "v1," + Base64.getEncoder().encodeToString(digest);
        } catch (GeneralSecurityException e) {
            // HmacSHA256 is guaranteed to exist on every JVM, so this is a programming error.
            throw new IllegalStateException("HMAC-SHA256 unavailable", e);
        }
    }

    /** Generates a new random destination secret: {@code whsec_} + 32 random bytes in base64. */
    public static String generateSecret() {
        byte[] bytes = new byte[SECRET_BYTES];
        RANDOM.nextBytes(bytes);
        return SECRET_PREFIX + Base64.getEncoder().encodeToString(bytes);
    }
}
