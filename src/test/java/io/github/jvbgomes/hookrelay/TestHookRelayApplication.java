package io.github.jvbgomes.hookrelay;

import org.springframework.boot.SpringApplication;

public class TestHookRelayApplication {

	public static void main(String[] args) {
		SpringApplication.from(HookRelayApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
