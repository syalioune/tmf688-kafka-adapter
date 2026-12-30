package com.syalioune.tmf688.adapter.api;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.core.MethodParameter;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyAdvice;

import com.syalioune.tmf688.adapter.api.model.TmfError;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * TMF630 attribute selection, {@code ?fields=a,b}, on every GET of the API: only the named first level attributes are
 * returned, plus {@code id} and {@code href} which identify the resource. {@code fields=none} therefore returns those
 * two only.
 */
@RestControllerAdvice(basePackageClasses = AttributeSelection.class)
class AttributeSelection implements ResponseBodyAdvice<Object> {

    private static final Set<String> ALWAYS = Set.of("id", "href");

    private final JsonMapper mapper;

    AttributeSelection(JsonMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public boolean supports(MethodParameter returnType, Class<? extends HttpMessageConverter<?>> converterType) {
        return true;
    }

    @Override
    public Object beforeBodyWrite(Object body, MethodParameter returnType, MediaType contentType,
            Class<? extends HttpMessageConverter<?>> converterType, ServerHttpRequest request,
            ServerHttpResponse response) {
        if (body == null || body instanceof TmfError || !(request instanceof ServletServerHttpRequest servlet)) {
            return body;
        }
        HttpServletRequest http = servlet.getServletRequest();
        String[] parameters = http.getParameterValues("fields");
        if (!"GET".equals(http.getMethod()) || parameters == null) {
            return body;
        }
        Set<String> fields = Arrays.stream(parameters)
                .flatMap(value -> Arrays.stream(value.split(",")))
                .map(String::trim)
                .filter(name -> !name.isEmpty())
                .collect(Collectors.toSet());
        if (fields.isEmpty()) {
            return body;
        }
        if (body instanceof List<?> list) {
            ArrayNode selected = mapper.createArrayNode();
            list.forEach(element -> selected.add(select(element, fields)));
            return selected;
        }
        return select(body, fields);
    }

    private JsonNode select(Object resource, Set<String> fields) {
        JsonNode tree = mapper.valueToTree(resource);
        if (!(tree instanceof ObjectNode object)) {
            return tree;
        }
        ObjectNode selected = mapper.createObjectNode();
        object.properties().stream()
                .filter(p -> ALWAYS.contains(p.getKey()) || fields.contains(p.getKey()))
                .forEach(p -> selected.set(p.getKey(), p.getValue()));
        return selected;
    }
}
