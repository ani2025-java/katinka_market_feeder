package com.katinka.katinka_market_feeder.websocket;


import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import com.upstox.ApiClient;
import com.upstox.ApiException;
import com.upstox.Configuration;
import com.upstox.api.WebsocketAuthRedirectResponse;
import com.upstox.auth.OAuth;
import com.upstox.marketdatafeeder.rpc.proto.MarketDataFeed;
import io.swagger.client.api.WebsocketApi;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.springframework.beans.factory.annotation.Value;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;

public class MarketFeederServerSocket {
    private static ServerSocket serverSocket;
    private static Socket clientSocket;
    private static DataOutputStream dataOutputStream;
//    private static List<String> instruments = new ArrayList<>(Arrays.asList("NSE_INDEX|Nifty Bank", "NSE_INDEX|Nifty 50"));

    private static final List<String> instruments = Arrays.asList(
            "NSE_INDEX|Nifty Bank", "NSE_INDEX|Nifty 50",
            "NSE_INDEX|Adani Enterprises",
            "NSE_INDEX|Adani Ports and SEZ",
            "NSE_INDEX|Apollo Hospitals",
            "NSE_INDEX|Asian Paints",
            "NSE_INDEX|Axis Bank",
            "NSE_INDEX|Bajaj Auto",
            "NSE_INDEX|Bajaj Finance",
            "NSE_INDEX|Bajaj Finserv",
            "NSE_INDEX|Bharat Petroleum Corp",
            "NSE_INDEX|Bharti Airtel",
            "NSE_INDEX|Britannia Industries",
            "NSE_INDEX|Cipla",
            "NSE_INDEX|Coal India",
            "NSE_INDEX|Divi's Laboratories",
            "NSE_INDEX|Dr. Reddy's Laboratories",
            "NSE_INDEX|Eicher Motors",
            "NSE_INDEX|Grasim Industries",
            "NSE_INDEX|HCL Technologies",
            "NSE_INDEX|HDFC Bank",
            "NSE_INDEX|Hero MotoCorp",
            "NSE_INDEX|Hindalco Industries",
            "NSE_INDEX|Hindustan Unilever",
            "NSE_INDEX|ICICI Bank",
            "NSE_INDEX|ITC",
            "NSE_INDEX|IndusInd Bank",
            "NSE_INDEX|Infosys",
            "NSE_INDEX|JSW Steel",
            "NSE_INDEX|Kotak Mahindra Bank",
            "NSE_INDEX|Larsen & Toubro",
            "NSE_INDEX|Mahindra & Mahindra",
            "NSE_INDEX|Maruti Suzuki",
            "NSE_INDEX|NTPC",
            "NSE_INDEX|Nestle India",
            "NSE_INDEX|Oil & Natural Gas Corp (ONGC)",
            "NSE_INDEX|Power Grid Corp",
            "NSE_INDEX|Reliance Industries",
            "NSE_INDEX|SBI Life Insurance",
            "NSE_INDEX|State Bank of India",
            "NSE_INDEX|Sun Pharma",
            "NSE_INDEX|Tata Consultancy Services (TCS)",
            "NSE_INDEX|Tata Consumer Products",
            "NSE_INDEX|Tata Motors",
            "NSE_INDEX|Tata Steel",
            "NSE_INDEX|Tech Mahindra",
            "NSE_INDEX|Titan Company",
            "NSE_INDEX|UPL",
            "NSE_INDEX|UltraTech Cement",
            "NSE_INDEX|Wipro",
            "NSE_INDEX|HDFC Life",
            "NSE_INDEX|Bajaj Holdings"
    );

    @Value("${UPSTOX_ACCESS_TOKEN}")
    private static String accessToken;

    public static void marketServerSocket() throws Exception {


        // Define your access token

        // Get an authenticated API client
        ApiClient authenticatedClient = authenticateApiClient(accessToken);

        // Get authorized WebSocket URI for market data feed
        URI serverUri = getAuthorizedWebSocketUri(authenticatedClient);
        System.out.println("WebSocket URI: " + serverUri);

        //Local Socket
        new Thread(() -> {
            try {
                serverSocket = new ServerSocket(9999);
                System.out.println("Waiting for client to connect...");
                clientSocket = serverSocket.accept();
                System.out.println("Client connected");
                dataOutputStream = new DataOutputStream(clientSocket.getOutputStream());
            } catch (IOException e) {
                e.printStackTrace();
            }
        }).start();


        // Create and connect the WebSocket client
        WebSocketClient client = createWebSocketClient(serverUri);
        client.connect();
    }

    private static ApiClient authenticateApiClient(String accessToken) {
        ApiClient defaultClient = Configuration.getDefaultApiClient();
        OAuth oAuth = (OAuth) defaultClient.getAuthentication("OAUTH2");
        oAuth.setAccessToken(accessToken);

        return defaultClient;
    }

    private static URI getAuthorizedWebSocketUri(ApiClient authenticatedClient) throws ApiException {
        WebsocketApi websocketApi = new WebsocketApi(authenticatedClient);
        WebsocketAuthRedirectResponse response = websocketApi.getMarketDataFeedAuthorize("2.0");

        return URI.create(response.getData()
                .getAuthorizedRedirectUri());
    }

    private static WebSocketClient createWebSocketClient(URI serverUri) {
        return new WebSocketClient(serverUri) {

            @Override
            public void onOpen(ServerHandshake handshakedata) {
                System.out.println("Opened connection");

                // Send subscription request after opening the connection
                sendSubscriptionRequest(this);
            }

            @Override
            public void onMessage(String message) {
                System.out.println("Received: " + message);
            }

            @Override
            public void onMessage(ByteBuffer bytes) {
                handleBinaryMessage(bytes);
            }

            @Override
            public void onClose(int code, String reason, boolean remote) {
                System.out.println("Connection closed by " + (remote ? "remote peer" : "us") + ". Info: " + reason);
            }

            @Override
            public void onError(Exception ex) {
                ex.printStackTrace();
            }
        };
    }

    private static void sendSubscriptionRequest(WebSocketClient client) {
        JsonObject requestObject = constructSubscriptionRequest();
        byte[] binaryData = requestObject.toString()
                .getBytes(StandardCharsets.UTF_8);

        System.out.println("Sending: " + requestObject);
        client.send(binaryData);
    }

    private static JsonObject constructSubscriptionRequest() {
        JsonObject dataObject = new JsonObject();
        dataObject.addProperty("mode", "full");

        JsonArray instrumentKeys = new Gson().toJsonTree(instruments)
                .getAsJsonArray();
        dataObject.add("instrumentKeys", instrumentKeys);

        JsonObject mainObject = new JsonObject();
        mainObject.addProperty("guid", UUID.randomUUID().toString());
        mainObject.addProperty("method", "sub");
        mainObject.add("data", dataObject);

        return mainObject;
    }

    private static <FeedResponse> void handleBinaryMessage(ByteBuffer bytes) {
        System.out.println("Received: " + bytes);

        try {

            MarketDataFeed.FeedResponse feedResponse = MarketDataFeed.FeedResponse.parseFrom(bytes.array());

            // Convert the protobuf object to a JSON string
            String jsonFormat = JsonFormat.printer()
                    .print(feedResponse);

            // Print the JSON string

            if (dataOutputStream != null) {
                dataOutputStream.writeUTF(jsonFormat);
                dataOutputStream.flush();
            }
//            System.out.println(jsonFormat);


        } catch (InvalidProtocolBufferException e) {
            System.out.println("Received unparseable message");
            e.printStackTrace();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}