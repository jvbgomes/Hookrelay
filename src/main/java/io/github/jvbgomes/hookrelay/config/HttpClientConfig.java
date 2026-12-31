package io.github.jvbgomes.hookrelay.config;

import java.net.http.HttpClient;
import java.util.concurrent.Executors;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class HttpClientConfig {

    @Bean
    HttpClient webhookHttpClient(HookRelayProperties properties) {
        return create(properties);
    }

    /**
     * Redirects are never followed: a 3xx is recorded as a permanent failure, so a destination cannot
     * bounce signed payloads to a URL nobody registered.
     */
    public static HttpClient create(HookRelayProperties properties) {
        return HttpClient.newBuilder()
                .connectTimeout(properties.delivery().connectTimeout())
                .followRedirects(HttpClient.Redirect.NEVER)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();
    }
}
