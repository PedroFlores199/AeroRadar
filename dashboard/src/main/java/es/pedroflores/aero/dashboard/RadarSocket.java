package es.pedroflores.aero.dashboard;

import es.pedroflores.aero.common.RegistryCodec;
import java.util.concurrent.*;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.*;
import org.springframework.web.socket.config.annotation.*;
import org.springframework.web.socket.handler.*;

@Component
public class RadarSocket extends TextWebSocketHandler {
  private final ConcurrentMap<String, WebSocketSession> sessions = new ConcurrentHashMap<>();
  private final RadarState state;

  public RadarSocket(RadarState state) {
    this.state = state;
  }

  public void afterConnectionEstablished(WebSocketSession session) {
    sessions.put(session.getId(), new ConcurrentWebSocketSessionDecorator(session, 2000, 2000000));
  }

  public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
    sessions.remove(session.getId());
  }

  @Scheduled(fixedDelay = 1000)
  public void broadcast() throws Exception {
    if (sessions.isEmpty()) return;
    var message = new TextMessage(RegistryCodec.JSON.writeValueAsString(state.snapshot()));
    for (var session : sessions.values()) {
      try {
        if (session.isOpen()) session.sendMessage(message);
        else sessions.remove(session.getId());
      } catch (Exception exception) {
        sessions.remove(session.getId());
        session.close();
      }
    }
  }

  @Configuration
  @EnableWebSocket
  static class Sockets implements WebSocketConfigurer {
    private final RadarSocket socket;

    Sockets(RadarSocket socket) {
      this.socket = socket;
    }

    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
      registry.addHandler(socket, "/ws");
    }
  }
}
