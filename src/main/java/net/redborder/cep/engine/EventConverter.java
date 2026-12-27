package net.redborder.cep.engine;

import io.siddhi.query.api.definition.Attribute;
import net.redborder.cep.config.StreamConfig;

import java.util.Map;

/** Turns a JSON event into the data of a stream: the attributes in order, null when missing or invalid. */
final class EventConverter {
    private EventConverter() { }

    static Object[] toData(Map<String, Object> event, StreamConfig stream) {
        Map<String, Attribute.Type> attributes = stream.getAttributes();
        Object[] data = new Object[attributes.size()];
        int i = 0;
        for (Map.Entry<String, Attribute.Type> a : attributes.entrySet()) {
            data[i++] = convert(event.get(a.getKey()), a.getValue());
        }
        return data;
    }

    static Object convert(Object v, Attribute.Type type) {
        if (v == null) return null;
        try {
            switch (type) {
                case STRING:
                    return v instanceof String ? v : v.toString();
                case INT:
                    return v instanceof Number ? ((Number) v).intValue() : Integer.valueOf(v.toString().trim());
                case LONG:
                    return v instanceof Number ? ((Number) v).longValue() : Long.valueOf(v.toString().trim());
                case FLOAT:
                    return v instanceof Number ? ((Number) v).floatValue() : Float.valueOf(v.toString().trim());
                case DOUBLE:
                    return v instanceof Number ? ((Number) v).doubleValue() : Double.valueOf(v.toString().trim());
                case BOOL:
                    if (v instanceof Boolean) return v;
                    String s = v.toString().trim();
                    if (s.equalsIgnoreCase("true")) return Boolean.TRUE;
                    if (s.equalsIgnoreCase("false")) return Boolean.FALSE;
                    return null;
                default:
                    return v;
            }
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
