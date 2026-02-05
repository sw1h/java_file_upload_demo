package com.alcedo.file.upload.service.impl;

import com.alcedo.file.upload.config.MinioUtil;
import com.alcedo.file.upload.utils.ResultEntity;
import com.alcedo.file.upload.utils.Uuid;
import com.alcedo.file.upload.domain.vo.PartFileIndexVo;
import com.alcedo.file.upload.service.FileUploadMinioService;
import com.alibaba.fastjson2.JSONObject;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

/**
 * Minio文件上传服务实现类
 * <p>
 * 该类实现了基于MinIO对象存储的文件上传功能，包括：
 * 1. 单文件直接上传到MinIO
 * 2. 分片上传到MinIO（支持大文件）
 * </p>
 * <p>
 * MinIO简介：
 * - 高性能分布式对象存储服务，兼容Amazon S3 API
 * - 适用于存储图片、视频、日志等非结构化数据
 * - 支持私有化部署，数据安全可控
 * </p>
 * <p>
 * 与本地存储方式的区别：
 * - 本地存储：文件直接保存到服务器磁盘
 * - MinIO存储：文件上传到MinIO服务，通过API访问
 * - MinIO优势：分布式、高可用、支持大规模存储
 * </p>
 *
 * @ClassName: FileUploadMinioServiceImpl
 * @Author: Alcedo
 * @CreateTime: 2023-05-16
 */
@Slf4j
@Service
public class FileUploadMinioServiceImpl implements FileUploadMinioService {

    /**
     * MinIO工具类，封装了MinIO客户端的常用操作
     */
    @Autowired
    private MinioUtil minioUtil;

    /**
     * Redis模板，用于记录分片上传进度
     * 使用Redis的原因：支持分布式环境下的并发控制和进度共享
     */
    @Autowired
    private RedisTemplate<String, Object> redisTemplate;

    /**
     * 单文件上传到MinIO
     * <p>
     * 实现原理：
     * 1. 生成唯一的对象名（UUID + 原文件名），避免文件名冲突
     * 2. 调用MinIO客户端将文件上传到指定的bucket
     * </p>
     *
     * @param file 要上传的文件
     * @return ResultEntity<Boolean> 上传结果
     */
    @Override
    public ResultEntity<Boolean> fileUploadMinio(MultipartFile file) {
        // 生成唯一的对象名：8位UUID + 下划线 + 原文件名
        // 例如：a1b2c3d4_document.pdf
        String objectName = Uuid.generateUniqueId(8) + "_" + file.getOriginalFilename();

        try {
            // 上传文件到MinIO的test桶
            Boolean aBoolean = minioUtil.uploadFile(file, "test", objectName);
            log.info("文件上传是否完成：{}", aBoolean);
            return ResultEntity.success(aBoolean, "文件上传完成！");
        } catch (Exception e) {
            log.info("文件上传异常！", e);
            return ResultEntity.error(false, "文件上传异常！");
        }
    }

    /**
     * 分片上传到MinIO
     * <p>
     * 实现原理：
     * 1. 将每个分片上传到MinIO的临时目录（temp/fileUid/）
     * 2. 使用Redis记录已上传的分片数量（原子递增操作）
     * 3. 当所有分片上传完成后，调用合并接口将分片合并成完整文件
     * 4. 合并完成后删除Redis中的进度记录
     * </p>
     * <p>
     * Redis的作用：
     * - 使用increment原子操作统计已上传分片数
     * - 支持分布式环境下的并发安全
     * - key格式：partCount:fileUid
     * </p>
     *
     * @param file       当前上传的分片文件
     * @param partFile   分片信息（JSON格式），包含fileUid、fileName、partIndex、partTotalNum
     * @param bucketName MinIO的桶名称
     * @return ResultEntity<Boolean> 上传结果
     */
    @Override
    public ResultEntity<Boolean> filePartUploadMinio(MultipartFile file, String partFile, String bucketName) {

        try {
            // 解析分片信息
            PartFileIndexVo partFileIndexVo = JSONObject.parseObject(partFile, PartFileIndexVo.class);

            // 构建MinIO中的对象路径：temp/fileUid/fileName_partIndex.temp
            // 例如：temp/abc123/video_0.temp, temp/abc123/video_1.temp
            String objectName = "temp/" + partFileIndexVo.getFileUid() + "/"
                    + partFileIndexVo.getFileName().substring(0, partFileIndexVo.getFileName().lastIndexOf(".")) + "_"
                    + partFileIndexVo.getPartIndex() + ".temp";

            // 上传分片到MinIO
            Boolean partState = minioUtil.uploadFile(file, bucketName, objectName);

            if (partState) {
                // === 使用Redis记录上传进度 ===
                // increment是原子操作，返回递增后的值
                // 多个请求并发时，每个分片上传成功后计数器+1
                Long result = redisTemplate.opsForValue().increment("partCount:" + partFileIndexVo.getFileUid());

                // 判断是否所有分片都已上传完成
                if (result.equals(partFileIndexVo.getPartTotalNum().longValue())) {
                    // === 所有分片上传完成，开始合并 ===
                    log.info("{}:开始合并分片请求...", partFileIndexVo.getFileName());

                    // 调用MinIO工具类的合并方法
                    // 该方法会按顺序读取所有分片，合并成完整文件，然后删除分片
                    Boolean complete = minioUtil.uploadFileComplete(bucketName, "temp/" + partFileIndexVo.getFileUid(),
                            partFileIndexVo.getFileName(), partFileIndexVo.getPartTotalNum());

                    // 合并成功后，删除Redis中的进度记录
                    Boolean delete = false;
                    if (complete) {
                        delete = redisTemplate.delete("partCount:" + partFileIndexVo.getFileUid());
                        log.info("{}:分片文件合并完成！", partFileIndexVo.getFileName());
                    }
                    return ResultEntity.success(complete && delete, partFileIndexVo.getFileUid());
                }
            }
            // 分片上传成功但未完成全部上传，返回当前分片索引
            return ResultEntity.success(partState, partFileIndexVo.getPartIndex().toString());
        } catch (Exception e) {
            log.info("文件上传异常！", e);
            return ResultEntity.error("文件上传异常！");
        }
    }

}
