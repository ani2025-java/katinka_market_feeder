package com.katinka.katinka_market_feeder;

import com.katinka.katinka_market_feeder.websocket.MarketFeederServerSocket;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class KatinkaMarketFeederApplication {

	public static void main(String[] args) throws Exception {

		SpringApplication.run(KatinkaMarketFeederApplication.class, args);
		MarketFeederServerSocket.marketServerSocket();
	}

}
