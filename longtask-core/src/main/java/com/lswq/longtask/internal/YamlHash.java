package com.lswq.longtask.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;

/**
 * 文件/YAML 哈希工具.
 */
public final class YamlHash {

    private YamlHash() {}

    public static String sha256(Path path) {
        try {
            byte[] bytes = Files.readAllBytes(path);
            return sha256Bytes(bytes);
        } catch (IOException e) {
            throw new RuntimeException("Cannot read " + path, e);
        }
    }

    public static String sha256(String yaml) {
        return sha256Bytes(yaml.getBytes(StandardCharsets.UTF_8));
    }

    public static String sha256Bytes(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] h = md.digest(bytes);
            StringBuilder sb = new StringBuilder();
            for (byte b : h) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static String yamlText(String yamlPath) {
        try {
            return Files.readString(Path.of(yamlPath), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new RuntimeException("Cannot read " + yamlPath, e);
        }
    }
}