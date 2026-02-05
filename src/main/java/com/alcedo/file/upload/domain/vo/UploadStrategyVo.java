package com.alcedo.file.upload.domain.vo;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 上传策略返回结果 - 供前端根据文件大小选择上传方式
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UploadStrategyVo {

    /**
     * 策略：single-单次上传 / chunk-分片上传 / resumable-断点续传
     */
    private String strategy;

    /**
     * 单次上传阈值（字节）
     */
    private Long singleMaxSize;

    /**
     * 断点续传阈值（字节）
     */
    private Long resumableMinSize;

    /**
     * 策略说明，便于前端展示
     */
    private String description;
}
