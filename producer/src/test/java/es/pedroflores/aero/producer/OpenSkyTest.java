package es.pedroflores.aero.producer;

import static org.junit.jupiter.api.Assertions.*;

import es.pedroflores.aero.common.RegistryCodec;
import org.junit.jupiter.api.Test;

class OpenSkyTest {
  @Test
  void usesPositionTimestampAndRejectsMissingOrOutOfBoundsCoordinates() throws Exception {
    var result =
        OpenSky.parse(
            RegistryCodec.JSON.readTree(
                """
                {"time":1794268900,"states":[
                ["ABCDEF","DEMO123 ","Spain",1794268800,1794268890,-3.2,40.2,null,false,200,270,-16,null,null,"7700"],
                ["aaaaaa",null,"Spain",null,1794268800,-3,40,1000,false,200,90,0,null,null,null],
                ["bbbbbb",null,"Spain",1794268800,1794268800,40,40,1000,false,200,90,0,null,null,null],
                ["cccccc",null,"Spain",1794268800,1794268800,null,40,1000,false,200,90,0,null,null,null]]}
                """));
    assertEquals(1, result.size());
    var event = result.getFirst();
    assertEquals("abcdef", event.icao);
    assertEquals("DEMO123", event.callsign);
    assertEquals(1794268800000L, event.eventTime);
    assertNull(event.altitudeM);
    assertEquals("7700", event.squawk);
  }
}
