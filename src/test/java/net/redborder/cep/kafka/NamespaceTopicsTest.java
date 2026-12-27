package net.redborder.cep.kafka;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class NamespaceTopicsTest {
    static final String NS = "0b4c6a5e-2f3d-4e1a-9c7b-8d6e5f4a3b2c";

    @Test
    void readsTheTopicsOfTheNamespaces() {
        Pattern p = NamespaceTopics.pattern(Set.of("rb_flow_post", "rb_monitor_post"));
        assertTrue(p.matcher("rb_flow_post").matches());
        assertTrue(p.matcher("rb_flow_post_" + NS).matches());
        assertTrue(p.matcher("rb_monitor_post_" + NS).matches());
        assertFalse(p.matcher("rb_flow_post_discard").matches());
        assertFalse(p.matcher("rb_flow").matches());
        assertFalse(p.matcher("rb_flow_post_" + NS + "_x").matches());
        assertFalse(p.matcher("rb_vault_post_" + NS).matches());
        // A name with regex characters is quoted
        assertFalse(NamespaceTopics.pattern(Set.of("rb.flow")).matcher("rbxflow").matches());
    }

    @Test
    void splitsTheNamespace() {
        assertEquals(Map.entry("rb_flow_post", NS), NamespaceTopics.split("rb_flow_post_" + NS));
        Map.Entry<String, String> plain = NamespaceTopics.split("rb_flow_post");
        assertEquals("rb_flow_post", plain.getKey());
        assertNull(plain.getValue());
        assertNull(NamespaceTopics.split("rb_flow_post_discard").getValue());
    }
}
