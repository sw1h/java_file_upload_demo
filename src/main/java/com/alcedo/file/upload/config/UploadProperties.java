package com.alcedo.file.upload.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 上传策略配置 - 根据文件大小自动选择上传方式
 * <ul>
 *   <li>小文件（≤ singleMaxSize）：直接单次上传</li>
 *   <li>中等文件（singleMaxSize ~ resumableMinSize）：分片上传</li>
 *   <li>大文件（≥ resumableMinSize）：断点续传</li>
 * </ul>
 */
@Data
@Component
@ConfigurationProperties(prefix = "file.upload")
public class UploadProperties {

    /**
     * 单次上传阈值（字节），小于等于此值使用单文件直接上传
     * 默认 10MB
     */
    private long singleMaxSize = 10 * 1024 * 1024L;

    /**
     * 断点续传阈值（字节），大于等于此值使用断点续传
     * 介于 singleMaxSize 与 resumableMinSize 之间使用分片上传
     * 默认 50MB
     */
    private long resumableMinSize = 50 * 1024 * 1024L;
}
