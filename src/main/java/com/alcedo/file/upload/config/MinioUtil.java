package com.alcedo.file.upload.config;

import io.minio.*;
import io.minio.errors.*;
import io.minio.messages.Item;
import lombok.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.util.StringUtils;
import org.springframework.web.multipart.MultipartFile;
import io.minio.MinioClient;

import javax.annotation.Resource;
import java.io.*;
import java.util.Objects;
import java.util.UUID;

/**
 * MinIO工具类 - 封装MinIO对象存储的常用操作
 * <p>
 * MinIO是一个高性能的分布式对象存储服务，兼容Amazon S3 API。
 * 本工具类封装了以下核心功能：
 * </p>
 * <ul>
 *   <li>客户端初始化 - 建立与MinIO服务器的连接</li>
 *   <li>桶操作 - 创建桶、检查桶是否存在</li>
 *   <li>文件操作 - 上传文件、检查文件是否存在、删除文件夹</li>
 *   <li>分片合并 - 将多个分片文件合并成完整文件</li>
 * </ul>
 * <p>
 * MinIO核心概念：
 * - Bucket（桶）：类似于文件系统的根目录，用于组织和管理对象
 * - Object（对象）：存储在桶中的文件，通过唯一的对象名访问
 * - objectName可以包含"/"，实现类似文件夹的层级结构
 * </p>
 *
 * @ClassName: MinioUtil
 * @Author: Alcedo
 * @CreateTime: 2023-06-12
 */
@Slf4j
@Data
@Configuration
public class MinioUtil {

    /**
     * MinIO客户端实例
     * 用于与MinIO服务器进行交互，执行各种存储操作
     */
    private MinioClient minioClient;

    /**
     * MinIO配置属性，从application.yml中读取
     * 包含：服务器IP、端口、访问密钥等
     */
    @Resource
    private MinioProperty minioProperties;




    /**
     * 初始化MinIO客户端（Spring Bean，应用启动时自动创建）
     * <p>
     * 创建流程：
     * 1. 从配置中读取MinIO服务器地址（IP + 端口）
     * 2. 使用Builder模式创建MinioClient
     * 3. 设置endpoint（服务地址）和credentials（访问凭证）
     * </p>
     * <p>
     * 注意事项：
     * - accessKey和secretKey类似于用户名密码，需妥善保管
     * - 生产环境建议使用HTTPS协议
     * </p>
     *
     * @return MinioClient MinIO客户端实例，失败返回null
     */
    @Bean
    public MinioClient getMinioClient() {

        try {
            // 构建MinIO服务地址，格式：http://ip:port
            String url = "http://" + minioProperties.getIp() + ":" + minioProperties.getPort();

            // 使用Builder模式创建MinIO客户端
            MinioClient minioClient = MinioClient.builder()
                    .endpoint(url)  // 设置服务端点
                    .credentials(minioProperties.getAccessKey(), minioProperties.getSecretKey())  // 设置访问凭证
                    .build();

            // 保存客户端实例供其他方法使用
            this.minioClient = minioClient;
            return minioClient;
        } catch (Exception e) {
            e.printStackTrace();
            log.info("创建minio客户端失败！", e);
            return null;
        }
    }

    /**
     * 创建存储桶
     * <p>
     * 桶（Bucket）是MinIO中存储对象的容器，类似于文件系统的根目录。
     * 每个桶都有唯一的名称，在同一个MinIO服务中不能重复。
     * </p>
     *
     * @param bucketName 桶名称（必须唯一，建议使用小写字母、数字和连字符）
     * @return Boolean true-创建成功，false-创建失败
     * @throws Exception 参数为空时抛出异常
     */
    public Boolean createBucket(String bucketName) throws Exception {
        // 参数校验
        if (!StringUtils.hasLength(bucketName)) {
            throw new RuntimeException("创建桶的时候，桶名不能为空！");
        }
        try {
            // 使用Builder模式构建创建桶的参数
            minioClient.makeBucket(MakeBucketArgs.builder()
                    .bucket(bucketName)
                    .build());
            return true;
        } catch (Exception e) {
            log.info("创建桶失败！", e);
            return false;
        }

    }

    /**
     * 检查存储桶是否存在
     * <p>
     * 在上传文件前，通常需要先检查目标桶是否存在。
     * 如果不存在，可以选择创建新桶或抛出异常。
     * </p>
     *
     * @param bucketName 桶名称
     * @return boolean true-存在，false-不存在
     * @throws Exception 参数为空或MinIO操作异常
     */
    public boolean checkBucketExist(String bucketName) throws Exception {
        if (!StringUtils.hasLength(bucketName)) {
            throw new RuntimeException("检测桶的时候，桶名不能为空！");
        }
        // 调用MinIO API检查桶是否存在
        return minioClient.bucketExists(BucketExistsArgs.builder().bucket(bucketName).build());
    }

    /**
     * 检测指定桶中是否存在某个文件（对象）
     * <p>
     * 通过获取对象的元数据（statObject）来判断文件是否存在。
     * 如果文件不存在，MinIO会抛出ErrorResponseException异常。
     * </p>
     *
     * @param objectName 对象名称（文件路径），如 "images/photo.jpg"
     * @param bucketName 桶名称
     * @return boolean true-文件存在，false-文件不存在
     * @throws Exception MinIO操作异常
     */
    public boolean getBucketFileExist(String objectName, String bucketName) throws Exception {
        if (!StringUtils.hasLength(objectName) || !StringUtils.hasLength(bucketName)) {
            throw new RuntimeException("检测文件的时候，文件名和桶名不能为空！");
        }

        try {
            // 同时检查桶存在且文件存在
            // statObject会返回对象的元数据，如果对象不存在会抛出异常
            return (minioClient.bucketExists(BucketExistsArgs.builder().bucket(bucketName).build()) &&
                    minioClient.statObject(StatObjectArgs.builder().bucket(bucketName).object(objectName).build()) != null);

        } catch (ErrorResponseException e) {
            // 文件不存在时MinIO抛出此异常，这是正常情况
            log.info("文件不存在 ! Object does not exist");
            return false;
        } catch (Exception e) {
            throw new Exception(e);
        }
    }

    /**
     * 删除文件夹（删除指定前缀的所有对象）
     * <p>
     * MinIO实际上没有文件夹的概念，"文件夹"是通过对象名的前缀模拟的。
     * 例如：temp/abc123/file1.txt 和 temp/abc123/file2.txt
     * 删除"文件夹" temp/abc123/ 实际上是删除所有以该前缀开头的对象。
     * </p>
     *
     * @param bucketName 桶名称
     * @param objectName 文件夹名（前缀）
     * @param isDeep     是否递归删除子目录中的文件
     * @return Boolean true-删除成功，false-删除失败
     */
    public Boolean deleteBucketFolder(String bucketName, String objectName, Boolean isDeep) {
        if (!StringUtils.hasLength(bucketName) || !StringUtils.hasLength(objectName)) {
            throw new RuntimeException("删除文件夹的时候，桶名或文件名不能为空！");
        }
        try {
            // 构建列举对象的参数：指定前缀和是否递归
            ListObjectsArgs args = ListObjectsArgs.builder()
                    .bucket(bucketName)
                    .prefix(objectName + "/")  // 前缀，模拟文件夹路径
                    .recursive(isDeep)  // 是否递归遍历子目录
                    .build();

            // 列举所有匹配前缀的对象
            Iterable<Result<Item>> listObjects = minioClient.listObjects(args);

            // 遍历并逐个删除
            listObjects.forEach(objectResult -> {
                try {
                    Item item = objectResult.get();
                    System.out.println(item.objectName());
                    // 删除单个对象
                    minioClient.removeObject(RemoveObjectArgs.builder()
                            .bucket(bucketName)
                            .object(item.objectName())
                            .build());
                } catch (Exception e) {
                    log.info("删除文件夹中的文件异常", e);
                }
            });
            return true;
        } catch (Exception e) {
            log.info("删除文件夹失败");
            return false;
        }
    }

    /**
     * 上传文件到MinIO
     * <p>
     * 核心上传方法，将MultipartFile上传到指定的桶和路径。
     * 使用流式上传，支持大文件，内存占用低。
     * </p>
     *
     * @param file       Spring封装的上传文件对象
     * @param bucketName 目标桶名称
     * @param objectName 对象名称（存储路径），支持"/"分隔的路径格式，如 "images/2023/photo.jpg"
     * @return Boolean true-上传成功，false-上传失败
     */
    public Boolean uploadFile(MultipartFile file, String bucketName, String objectName) {

        // 参数校验
        if (Objects.isNull(file) || Objects.isNull(bucketName)) {
            throw new RuntimeException("文件或者桶名参数不全！");
        }

        try {
            // 默认内容类型：二进制流（当无法确定文件类型时使用）
            String contentType = MediaType.APPLICATION_OCTET_STREAM_VALUE;

            // 获取文件输入流
            InputStream inputStream = file.getInputStream();

            // 构建上传参数
            PutObjectArgs args = PutObjectArgs.builder()
                    .bucket(bucketName)      // 目标桶
                    .object(objectName)       // 对象名（存储路径）
                    .stream(inputStream, file.getSize(), -1)  // 流式上传：输入流、文件大小、分片大小（-1表示自动）
                    .contentType(file.getContentType())       // 内容类型（如image/jpeg, application/pdf等）
                    .build();

            // 执行上传，返回响应对象
            ObjectWriteResponse response = minioClient.putObject(args);

            // 关闭输入流
            inputStream.close();

            // 通过etag判断上传是否成功（etag是对象的唯一标识/校验码）
            return response.etag() != null;
        } catch (Exception e) {
            log.info("单文件上传失败！", e);
            return false;
        }
    }

    /**
     * 合并分片文件
     * <p>
     * 分片上传完成后，调用此方法将所有分片合并成完整文件。
     * </p>
     * <p>
     * 合并流程：
     * 1. 校验MinIO中的分片数量是否与预期一致
     * 2. 按顺序读取所有分片的输入流
     * 3. 使用SequenceInputStream将多个流串联成一个流
     * 4. 将合并后的流上传为新的完整文件
     * 5. 删除临时分片文件
     * </p>
     * <p>
     * 技术要点：
     * - SequenceInputStream：将多个InputStream串联，按顺序读取
     * - MockMultipartFile：Spring提供的测试工具类，可将InputStream包装为MultipartFile
     * </p>
     *
     * @param bucketName 桶名称
     * @param folderName 分片文件所在的文件夹路径，如 "temp/abc123"
     * @param objectName 合并后的目标文件名
     * @param partNum    预期的分片总数
     * @return Boolean true-合并成功，false-合并失败
     */
    public Boolean uploadFileComplete(String bucketName, String folderName, String objectName, Integer partNum) {

        try {
            // 列举临时文件夹下的所有分片文件
            Iterable<Result<Item>> listObjects = minioClient.listObjects(
                    ListObjectsArgs.builder()
                            .bucket(bucketName)
                            .prefix(folderName + "/")  // 文件夹前缀
                            .build());

            // 统计MinIO中实际的分片数量
            Integer num = 0;
            for (Result<Item> result : listObjects) {
                num++;
            }

            // 校验分片数量：实际数量必须与预期数量一致
            // 防止分片丢失导致合并后文件不完整
            if (!num.equals(partNum)) {
                log.info("文件 {} 分片合并的时候，检测到实际分片数 {} 和预计分片数 {} 不一致", folderName, num, partNum);
                return false;
            }

            // === 按顺序读取并合并所有分片 ===
            InputStream inputStream = null;
            log.info("开始合并文件 {} 分片合并，实际分片数 {} 和预计分片数 {}", folderName, num, partNum);

            for (int i = 0; i < num; i++) {
                // 构建分片文件的完整路径
                // 格式：folderName/fileName_index.temp，如 temp/abc123/video_0.temp
                String tempName = folderName + "/" + objectName.substring(0, objectName.lastIndexOf(".")) + "_" + i + ".temp";
                try {
                    // 从MinIO获取分片文件的输入流
                    InputStream response = minioClient.getObject(
                            GetObjectArgs.builder().bucket(bucketName).object(tempName).build());

                    // 使用SequenceInputStream串联多个流
                    // 第一个分片直接赋值，后续分片依次串联
                    if (inputStream == null) {
                        inputStream = response;
                    } else {
                        // SequenceInputStream会先读完第一个流，再读第二个流
                        inputStream = new SequenceInputStream(inputStream, response);
                    }
                } catch (Exception e) {
                    log.info("读取分片文件失败！", e);
                }
            }

            // 空流检查
            if (inputStream == null) {
                log.info("合并流数据为空！");
                return false;
            }

            // 将合并后的流包装为MockMultipartFile（便于使用putObject上传）
            MockMultipartFile file = new MockMultipartFile(objectName, inputStream);

            // === 上传合并后的完整文件 ===
            PutObjectArgs args = PutObjectArgs.builder()
                    .bucket(bucketName)
                    .object(objectName)  // 最终文件名（不包含temp路径）
                    .stream(file.getInputStream(), file.getSize(), -1)
                    .build();
            String etag = minioClient.putObject(args).etag();

            // === 删除临时分片文件 ===
            if (etag != null) {
                // 重新列举并删除所有分片
                listObjects.forEach(objectResult -> {
                    try {
                        Item item = objectResult.get();
                        minioClient.removeObject(RemoveObjectArgs.builder()
                                .bucket(bucketName)
                                .object(item.objectName())
                                .build());
                    } catch (Exception e) {
                        log.info("删除文件夹中的文件异常", e);
                    }
                });
                log.info("{}:临时文件夹文件已删除！", folderName);
            }

            inputStream.close();
            return etag != null;
        } catch (Exception e) {
            log.info("合并 {} - {} 文件失败！", folderName, objectName, e);
            return false;
        }
    }

    /**
     * 生成指定长度的唯一标识符
     * <p>
     * 使用UUID生成随机字符串，并截取指定长度。
     * 用于生成文件名前缀，避免文件名冲突。
     * </p>
     *
     * @param length 需要的字符长度
     * @return String 唯一标识符字符串
     */
    public static String generateUniqueId(int length) {
        // 生成随机UUID
        UUID uuid = UUID.randomUUID();
        // 移除UUID中的连字符，得到32位的十六进制字符串
        String hash = uuid.toString().replaceAll("-", "");
        // 截取指定长度（不超过原字符串长度）
        return hash.substring(0, Math.min(length, hash.length()));
    }

}
