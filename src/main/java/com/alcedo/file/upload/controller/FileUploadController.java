package com.alcedo.file.upload.controller;

import com.alcedo.file.upload.config.UploadProperties;
import com.alcedo.file.upload.domain.vo.DiskFileIndexVo;
import com.alcedo.file.upload.domain.vo.PointFileIndexVo;
import com.alcedo.file.upload.domain.vo.UploadStrategyVo;
import com.alcedo.file.upload.service.FileUploadService;
import com.alcedo.file.upload.utils.ResultEntity;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.util.List;

/**
 * 文件上传控制器 - 本地存储方式
 * <p>
 * 提供多种文件上传接口，将文件保存到服务器本地磁盘。
 * 支持的上传方式：
 * </p>
 * <ul>
 *   <li>单文件上传 - 小文件直接上传</li>
 *   <li>多文件上传 - 批量文件同时上传</li>
 *   <li>单文件分片上传 - 大文件分片后逐个上传</li>
 *   <li>多文件分片上传 - 多个大文件并行分片上传</li>
 *   <li>秒传 - 通过MD5比对跳过已存在的文件</li>
 *   <li>断点续传 - 记录进度，支持中断后继续上传</li>
 * </ul>
 * <p>
 * 注意：@CrossOrigin注解允许跨域访问，生产环境需配置具体的允许域名
 * </p>
 *
 * @ClassName: FileUploadController
 * @Author: Alcedo
 * @CreateTime: 2023-05-16
 */
@Slf4j
@RestController
@RequestMapping("/fileUpload")
@CrossOrigin  // 允许跨域请求（前后端分离时需要）
public class FileUploadController {

    /**
     * 文件上传服务，处理具体的上传逻辑
     */
    @Autowired
    private FileUploadService fileUploadService;

    @Autowired
    private UploadProperties uploadProperties;

    /**
     * 根据文件大小获取上传策略（供智能上传使用）
     * <p>
     * 策略规则：≤singleMaxSize 单次上传，&lt;resumableMinSize 分片上传，≥resumableMinSize 断点续传
     * </p>
     *
     * @param fileSize 文件大小（字节）
     * @return 推荐策略及阈值配置
     */
    @GetMapping("/uploadStrategy")
    public ResultEntity<UploadStrategyVo> getUploadStrategy(@RequestParam("fileSize") long fileSize) {
        String strategy;
        String description;
        if (fileSize <= uploadProperties.getSingleMaxSize()) {
            strategy = "single";
            description = "单次上传（小文件）";
        } else if (fileSize < uploadProperties.getResumableMinSize()) {
            strategy = "chunk";
            description = "分片上传（中等文件）";
        } else {
            strategy = "resumable";
            description = "断点续传（大文件）";
        }
        UploadStrategyVo vo = UploadStrategyVo.builder()
                .strategy(strategy)
                .singleMaxSize(uploadProperties.getSingleMaxSize())
                .resumableMinSize(uploadProperties.getResumableMinSize())
                .description(description)
                .build();
        return ResultEntity.success(vo);
    }

    /**
     * 单文件上传接口
     * <p>
     * 适用场景：小文件上传（建议10MB以内）
     * 前端调用：使用FormData封装文件，字段名为"file"
     * </p>
     *
     * @param file 上传的文件（form-data格式）
     * @return ResultEntity<Boolean> 上传结果
     */
    @PostMapping("/singleFileUpload")
    public ResultEntity<Boolean> singleFileUpload(@RequestParam("file") MultipartFile file) {
        log.info("单文件上传操作,文件大小为:{}", file.getSize());
        ResultEntity<Boolean> result = fileUploadService.singleFileUpload(file);
        return result;
    }

    /**
     * 多文件上传接口
     * <p>
     * 适用场景：同时上传多个小文件
     * 前端调用：使用FormData封装文件数组，字段名为"files"
     * </p>
     *
     * @param files 上传的文件数组
     * @return ResultEntity 上传结果
     */
    @PostMapping("/multipleFileUpload")
    public ResultEntity multipleFileUpload(@RequestParam("files") MultipartFile[] files) {
        log.info("多文件上传操作,文件个数:{}", files.length);
        ResultEntity result = fileUploadService.multipleFileUpload(files);
        return result;
    }

    /**
     * 单文件分片上传接口
     * <p>
     * 适用场景：大文件上传（视频、压缩包等）
     * 前端处理：将文件切片后逐个调用此接口上传
     * 服务端处理：接收分片 -> 存储临时文件 -> 全部上传完成后合并
     * </p>
     *
     * @param filePart  当前分片文件内容
     * @param partIndex 当前分片索引（从0开始）
     * @param partNum   文件总分片数
     * @param fileName  原始文件名
     * @param fileUid   文件唯一标识（前端生成，用于关联同一文件的所有分片）
     * @return ResultEntity<Boolean> 返回当前分片索引，用于校验
     */
    @PostMapping("/singleFilePartUpload")
    public ResultEntity<Boolean> singleFilePartUpload(@RequestParam("filePart") MultipartFile filePart,
                                                @RequestParam("partIndex") Integer partIndex,
                                                @RequestParam("partNum") Integer partNum,
                                                @RequestParam("fileName") String fileName,
                                                @RequestParam("fileUid") String fileUid) {
        log.info("单文件分片上传,总片数:{},分片数:{},文件名:{},大小:{},uid:{}", partNum, partIndex, fileName, filePart.getSize(), fileUid);
        ResultEntity<Boolean> result = fileUploadService.singleFilePartUpload(filePart, partIndex, partNum, fileName, fileUid);
        return result;
    }

    /**
     * 多文件分片上传接口
     * <p>
     * 适用场景：多个大文件同时上传
     * 特点：每个文件独立分片上传，互不影响
     * </p>
     *
     * @param filePart  当前分片文件内容
     * @param partIndex 当前分片索引（从0开始）
     * @param partNum   该文件的总分片数
     * @param fileName  原始文件名
     * @param fileUid   文件唯一标识
     * @return ResultEntity<String> 返回分片索引和文件标识
     */
    @PostMapping("/multipleFilePartUpload")
    public ResultEntity<String> multipleFilePartUpload(@RequestParam("filePart") MultipartFile filePart,
                                                 @RequestParam("partIndex") Integer partIndex,
                                                 @RequestParam("partNum") Integer partNum,
                                                 @RequestParam("fileName") String fileName,
                                                 @RequestParam("fileUid") String fileUid) {
        log.info("多文件分片上传,总片数:{},分片数:{},文件名:{},大小:{},uid:{}", partNum, partIndex, fileName, filePart.getSize(), fileUid);
        ResultEntity<String> result = fileUploadService.multipleFilePartUpload(filePart, partIndex, partNum, fileName, fileUid);
        return result;
    }

    /**
     * 秒传上传接口
     * <p>
     * 适用场景：网盘类应用，相同文件无需重复上传
     * 前端处理：
     * 1. 先调用checkDiskFile获取服务器已存在的分片
     * 2. 只上传服务器不存在的分片
     * 3. fileOther参数携带已存在分片的索引信息，合并时直接引用
     * </p>
     *
     * @param filePart  当前分片文件（仅上传服务器不存在的）
     * @param fileInfo  当前分片信息（JSON格式）
     * @param fileOther 服务器已存在的分片信息列表（JSON数组，包含文件路径索引）
     * @return ResultEntity<String> 上传结果
     */
    @PostMapping("/multipleFilePartFlashUpload")
    public ResultEntity<String> multipleFilePartFlashUpload(@RequestParam("filePart") MultipartFile filePart,
                                                      @RequestParam("fileInfo") String fileInfo,
                                                      @RequestParam("fileOther") String fileOther) {
        log.info("多文件(分片)秒传,文件大小:{};文件信息:{};其他信息:{}", filePart.getSize(), fileInfo, fileOther);

        ResultEntity<String> result = fileUploadService.multipleFilePartFlashUpload(filePart, fileInfo, fileOther);
        return result;
    }

    /**
     * 断点续传上传接口
     * <p>
     * 适用场景：网络不稳定环境，大文件上传中断后继续
     * 前端处理：
     * 1. 上传前调用checkUploadFileIndex获取已上传的分片列表
     * 2. 跳过已上传的分片，只上传剩余部分
     * </p>
     *
     * @param filePart 当前分片文件
     * @param fileInfo 分片信息（JSON格式，包含文件MD5、分片索引等）
     * @return ResultEntity<String> 返回文件MD5和分片索引
     */
    @PostMapping("/singleFilePartPointUpload")
    public ResultEntity<String> singleFilePartPointUpload(@RequestParam("filePart") MultipartFile filePart,
                                                    @RequestParam("fileInfo") String fileInfo) {
        ResultEntity<String> result = fileUploadService.singleFilePartPointUpload(filePart, fileInfo);
        return result;
    }

    /**
     * 秒传预检接口 - 检测服务器已存在的文件分片
     * <p>
     * 调用时机：在秒传上传前调用
     * 功能：比对MD5值，返回服务器已存在的分片列表
     * 前端后续处理：跳过返回列表中的分片，实现"秒传"
     * </p>
     *
     * @param upLoadFileListMd5 待上传文件的分片MD5列表
     * @return ResultEntity<List<DiskFileIndexVo>> 服务器已存在的分片信息（包含路径索引）
     */
    @PostMapping("/checkDiskFile")
    public ResultEntity<List<DiskFileIndexVo>> checkDiskFile(@RequestBody List<DiskFileIndexVo> upLoadFileListMd5) {
        log.info("检测服务器磁盘文件和需要上传的md5值");
        ResultEntity<List<DiskFileIndexVo>> result = fileUploadService.checkDiskFile(upLoadFileListMd5);
        return result;
    }

    /**
     * 断点续传预检接口 - 检测文件上传进度
     * <p>
     * 调用时机：在断点续传上传前调用
     * 功能：根据文件MD5查询已上传成功的分片列表
     * 前端后续处理：跳过已上传的分片，继续上传剩余部分
     * </p>
     *
     * @param pointFileIndexVo 文件信息（包含文件MD5）
     * @return ResultEntity<PointFileIndexVo> 已上传的分片索引列表
     */
    @PostMapping("/checkUploadFileIndex")
    public ResultEntity<PointFileIndexVo> checkUploadFileIndex(@RequestBody PointFileIndexVo pointFileIndexVo) {
        log.info("检测服务器中文件上传进度，{}", pointFileIndexVo);
        ResultEntity<PointFileIndexVo> result = fileUploadService.checkUploadFileIndex(pointFileIndexVo);
        return result;
    }

    /**
     * 测试接口 - 用于验证服务是否正常运行
     *
     * @return ResultEntity<String> 测试结果
     */
    @PostMapping("/test")
    public ResultEntity<String> test() {
        log.info("测试接口");
        return ResultEntity.success("测试通过");
    }

    /**
     * 诊断接口 - 查看指定文件的上传状态
     * 用于排查上传卡住的问题
     * 
     * 访问方式: GET /fileUpload/diagnose/你的fileUid
     * 例如: GET /fileUpload/diagnose/1769928185763
     *
     * @param fileUid 文件唯一标识
     * @return 诊断信息
     */
    @GetMapping("/diagnose/{fileUid}")
    public ResultEntity<java.util.Map<String, Object>> diagnose(@PathVariable String fileUid) {
        log.info("收到诊断请求，fileUid: {}", fileUid);
        java.util.Map<String, Object> status = fileUploadService.getUploadStatus(fileUid);
        return ResultEntity.success(status);
    }
}
