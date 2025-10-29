package com.consumerv2.windowconsumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class WindowconsumerApplication {

	public static void main(String[] args) {
		SpringApplication.run(WindowconsumerApplication.class, args);
	}

}
