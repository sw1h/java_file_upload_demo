package com.alcedo.file.upload.service.impl;

import com.alcedo.file.upload.executor.MultipleFileTaskExecutor;
import com.alcedo.file.upload.executor.PartMergeFlashTaskExecutor;
import com.alcedo.file.upload.executor.PartMergeTaskExecutor;
import com.alcedo.file.upload.service.FileUploadService;
import com.alcedo.file.upload.utils.ResultEntity;
import com.alcedo.file.upload.domain.vo.DiskFileIndexVo;
import com.alcedo.file.upload.domain.vo.PointFileIndexVo;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;
import org.springframework.util.DigestUtils;
import org.springframework.web.multipart.MultipartFile;

import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * 文件上传服务实现类
 * <p>
 * 该类实现了多种文件上传方式，包括：
 * 1. 单文件上传 - 直接将文件写入服务器指定路径
 * 2. 多文件上传 - 使用多线程并行处理多个文件的上传
 * 3. 单文件分片上传 - 将大文件分割成多个小片段逐个上传，最后合并
 * 4. 多文件分片上传 - 支持多个大文件同时进行分片上传
 * 5. 秒传功能 - 通过MD5值比对，跳过服务器已存在的文件分片
 * 6. 断点续传 - 记录上传进度，支持中断后继续上传
 * </p>
 *
 * @ClassName: FileUploadServiceImpl
 * @Author: Alcedo
 * @CreateTime: 2023-05-16
 */
@Slf4j
@Service
public class FileUploadServiceImpl implements FileUploadService {

    /**
     * 分片合并状态标记Map（线程安全）
     * key: 文件的唯一标识(fileUid)
     * value: 分片数量
     * 用于防止多个线程同时对同一文件进行分片合并操作（简易的并发控制）
     * 注意：分布式环境下建议使用Redis分布式锁替代
     */
    private final ConcurrentHashMap<String, Integer> isMergePart = new ConcurrentHashMap<>();

    /**
     * 分片上传计数器（线程安全）- 核心优化点
     * key: 文件的唯一标识(fileUid 或 fileMd5)
     * value: 已上传成功的分片数量（原子计数器）
     * 
     * 优化说明：
     * - 替代原来的 listFiles() 方式判断分片是否全部上传
     * - listFiles() 在文件数量多时（如5000+分片）性能极差，会导致服务器卡死
     * - 使用 AtomicInteger 原子计数，O(1) 时间复杂度判断是否完成
     * - 线程安全，支持高并发场景
     */
    private final ConcurrentHashMap<String, AtomicInteger> uploadedPartsCounter = new ConcurrentHashMap<>();

    /**
     * 上传进度记录Map（用于断点续传，线程安全）
     * key: 文件的MD5值
     * value: 已上传成功的分片索引列表
     * 用于记录每个文件已成功上传的分片，支持断点续传时跳过已上传分片
     */
    private final ConcurrentHashMap<String, List<String>> uploadProgress = new ConcurrentHashMap<>();

    /**
     * 服务器磁盘已存在文件的索引信息缓存（用于秒传功能）
     * 存储服务器上所有已存在文件的MD5值和文件名映射关系
     * 实际生产环境建议存储到数据库或Redis中
     */
    private static List<DiskFileIndexVo> diskFileIndexVos;

    /**
     * 获取CPU核心数，用于动态计算线程池大小
     */
    private static final int CPU_CORES = Runtime.getRuntime().availableProcessors();

    /**
     * 文件处理线程池 - 根据CPU核心数动态配置
     * <p>
     * 配置原则（针对IO密集型任务）：
     * - 核心线程数 = CPU核心数 × 2（IO等待时CPU空闲，可以让其他线程利用）
     * - 最大线程数 = CPU核心数 × 4（预留弹性空间应对突发请求）
     * - 空闲时间 = 60秒（超过核心线程数的线程空闲60秒后回收）
     * - 等待队列 = 100（有界队列，防止任务无限堆积导致OOM）
     * - 线程工厂 = 自定义命名（便于日志排查和监控）
     * - 拒绝策略 = CallerRunsPolicy（队列满时由调用线程执行，保证任务不丢失）
     * </p>
     * <p>
     * 为什么是IO密集型？
     * - 文件上传/分片合并主要是磁盘读写操作
     * - 大部分时间CPU在等待IO完成
     * - 因此可以配置更多线程来提高并发处理能力
     * </p>
     */
    private final ThreadPoolExecutor partMergeTask = new ThreadPoolExecutor(
            // 核心线程数：CPU核心数 × 2
            CPU_CORES * 2,
            // 最大线程数：CPU核心数 × 4
            CPU_CORES * 4,
            // 空闲线程存活时间：60秒
            60, TimeUnit.SECONDS,
            // 有界阻塞队列：容量100，防止任务无限堆积
            new ArrayBlockingQueue<>(100),
            // 自定义线程工厂：设置线程名称，便于排查问题
            new ThreadFactory() {
                private final AtomicInteger threadNumber = new AtomicInteger(1);
                @Override
                public Thread newThread(Runnable r) {
                    Thread t = new Thread(r, "file-merge-pool-" + threadNumber.getAndIncrement());
                    // 设置为非守护线程，确保任务执行完成
                    t.setDaemon(false);
                    // 设置普通优先级
                    t.setPriority(Thread.NORM_PRIORITY);
                    return t;
                }
            },
            // 拒绝策略：由调用线程执行（保证任务不丢失，但会阻塞调用线程）
            new ThreadPoolExecutor.CallerRunsPolicy()
    );

    /**
     * 打印线程池配置信息（启动时输出，便于确认配置）
     */
    @javax.annotation.PostConstruct
    public void printThreadPoolConfig() {
        log.info("====== 文件处理线程池配置 ======");
        log.info("CPU核心数: {}", CPU_CORES);
        log.info("核心线程数: {}", partMergeTask.getCorePoolSize());
        log.info("最大线程数: {}", partMergeTask.getMaximumPoolSize());
        log.info("队列容量: {}", ((ArrayBlockingQueue<?>) partMergeTask.getQueue()).remainingCapacity());
        log.info("空闲线程存活时间: 60秒");
        log.info("拒绝策略: CallerRunsPolicy");
        log.info("================================");
    }

    /**
     * 单文件上传
     * <p>
     * 实现原理：直接将传入的文件通过IO流形式写入服务器指定路径下
     * 适用场景：小文件上传，文件大小建议不超过10MB
     * </p>
     *
     * @param file 前端上传的文件对象（Spring封装的MultipartFile）
     * @return ResultEntity<Boolean> 上传结果，包含成功/失败状态和提示信息
     */
    @Override
    public ResultEntity<Boolean> singleFileUpload(MultipartFile file) {
        // 构建文件存储路径（实际生产环境应配置为服务器专用存储路径）
        String filePath = System.getProperty("user.dir") + "\\file\\";
        File dir = new File(filePath);
        // 如果存储目录不存在则创建
        if (!dir.exists()) dir.mkdir();

        // 空文件校验
        if (file == null) {
            return ResultEntity.error(false, "上传文件为空！");
        }

        InputStream fileInputStream = null;
        FileOutputStream fileOutputStream = null;
        try {
            // 获取原始文件名
            String filename = file.getOriginalFilename();
            // 创建文件输出流，指向目标存储路径
            fileOutputStream = new FileOutputStream(filePath + filename);
            // 获取上传文件的输入流
            fileInputStream = file.getInputStream();

            // 创建8KB大小的缓冲区，用于分批读写数据
            byte[] buf = new byte[1024 * 8];
            int length;
            // 循环读取输入流数据，每次最多读取8KB
            // read()方法返回实际读取的字节数，当到达流末尾时返回-1
            while ((length = fileInputStream.read(buf)) != -1) {
                // 将读取到的数据写入输出流（即写入到目标文件）
                fileOutputStream.write(buf, 0, length);
            }
            log.info("单文件上传完成！文件路径:{},文件名:{},文件大小:{}", filePath, filename, file.getSize());
            return ResultEntity.success(true, "单文件上传完成！");
        } catch (IOException e) {
            return ResultEntity.error(true, "单文件上传失败！");
        } finally {
            // 确保流资源被正确关闭，防止资源泄漏
            try {
                if (fileOutputStream != null) {
                    fileOutputStream.close();
                    fileOutputStream.flush();
                }
                if (fileInputStream != null) {
                    fileInputStream.close();
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    /**
     * 多文件上传
     * <p>
     * 实现原理：使用线程池并行处理多个文件的写入操作，提高上传效率
     * 每个文件的写入逻辑与单文件上传相同，但通过多线程并行执行
     * 适用场景：需要同时上传多个文件的场景
     * </p>
     *
     * @param files 前端上传的文件数组
     * @return ResultEntity<Boolean> 上传结果
     */
    @Override
    public ResultEntity<Boolean> multipleFileUpload(MultipartFile[] files) {
        // 构建文件存储路径
        String filePath = System.getProperty("user.dir") + "\\file\\";
        File dir = new File(filePath);
        if (!dir.exists()) dir.mkdir();

        // 空文件校验
        if (files.length == 0) {
            return ResultEntity.error(false, "上传文件为空！");
        }

        // 用于存储每个文件的上传结果信息
        ArrayList<String> uploadFiles = new ArrayList<>();
        try {
            // 存储每个文件写入任务的Future对象，用于获取异步执行结果
            ArrayList<Future<String>> futures = new ArrayList<>();

            // 为每个文件创建一个写入任务，提交到线程池异步执行
            // MultipleFileTaskExecutor是自定义的Callable任务，负责单个文件的IO写入
            for (MultipartFile file : files) {
                futures.add(partMergeTask.submit(new MultipleFileTaskExecutor(filePath, file)));
            }

            // 轮询等待所有文件写入任务完成
            // 使用Future.isDone()检查任务是否执行完毕
            int count = 0;
            while (count != futures.size()) {
                for (Future<String> future : futures) {
                    if (future.isDone()) {
                        // 获取任务执行结果（文件信息）
                        uploadFiles.add(future.get());
                        count++;
                    }
                }
                // 短暂休眠，避免CPU空转
                Thread.sleep(1);
            }
            log.info("多文件上传完成！文件路径:{},文件信息:{}", filePath, uploadFiles);
            return ResultEntity.success(true, "多文件上传完成！");
        } catch (Exception e) {
            log.error("多文件分片上传失败!", e);
            return ResultEntity.error(true, "多文件上传失败！");
        }

    }

    /**
     * 单文件分片上传
     * <p>
     * 实现原理：
     * 1. 前端将大文件切割成多个小分片（如每片5MB），逐个上传到服务器
     * 2. 服务器将每个分片存储到以fileUid命名的临时文件夹中
     * 3. 当所有分片都上传完成后，按顺序合并分片成完整文件
     * 4. 合并完成后删除临时分片文件和临时文件夹
     * </p>
     * <p>
     * 适用场景：大文件上传（如视频、压缩包等），可避免单次请求超时
     * 优点：支持大文件上传、可结合断点续传
     * </p>
     *
     * @param filePart  当前上传的分片文件
     * @param partIndex 当前分片的索引（从0开始）
     * @param partNum   文件总分片数量
     * @param fileName  原始文件名
     * @param fileUid   文件唯一标识（前端生成，用于关联同一文件的所有分片）
     * @return ResultEntity<Boolean> 返回当前分片索引，用于前端校验
     */
    @Override
    public ResultEntity<Boolean> singleFilePartUpload(MultipartFile filePart, Integer partIndex, Integer partNum, String fileName, String fileUid) {
        // 最终文件存储路径
        String filePath = System.getProperty("user.dir") + "\\file\\";
        // 临时分片存储路径，以fileUid作为文件夹名，确保不同文件的分片隔离
        String tempPath = filePath + "temp\\" + fileUid;
        File dir = new File(tempPath);
        // 递归创建临时目录（包含父目录）
        if (!dir.exists()) dir.mkdirs();

        // 构建分片临时文件名：原文件名_分片索引.part
        // 注意：文件名中的特殊字符（如单引号）可能导致问题，这里做简单处理
        String safeFileName = fileName.replace("'", "_").replace("\"", "_");
        String tempFileNamePath = tempPath + "\\" + safeFileName + "_" + partIndex + ".part";
        
        try {
            // 使用transferTo方法直接将分片文件保存到指定路径
            File targetFile = new File(tempFileNamePath);
            filePart.transferTo(targetFile);

            // === 使用原子计数器记录已上传分片数 ===
            AtomicInteger counter = uploadedPartsCounter.computeIfAbsent(fileUid, k -> new AtomicInteger(0));
            int uploadedCount = counter.incrementAndGet();
            
            // 每100个分片打印一次进度
            if (uploadedCount % 100 == 0 || uploadedCount == partNum) {
                log.info("分片进度: {}/{} ({}%) - {}", uploadedCount, partNum, 
                        String.format("%.1f", uploadedCount * 100.0 / partNum), safeFileName);
            }

            // 使用计数器判断是否所有分片都已上传
            if (uploadedCount == partNum) {
                // === 所有分片上传完成，开始合并 ===

                // 并发控制：使用 putIfAbsent 原子操作
                if (isMergePart.putIfAbsent(fileUid, partNum) != null) {
                    return ResultEntity.success(true, partIndex.toString());
                }
                
                log.info("====== 所有分片上传完成，开始合并 ======");
                log.info("文件名: {}, 安全文件名: {}, 总分片: {}, fileUid: {}", fileName, safeFileName, partNum, fileUid);

                // === 将合并操作提交到线程池异步执行，避免阻塞当前请求 ===
                final String finalFilePath = filePath;
                final String finalTempPath = tempPath;
                final String finalSafeFileName = safeFileName;  // 使用安全文件名
                final String finalOriginalFileName = fileName;   // 保留原始文件名用于最终文件
                final int finalPartNum = partNum;
                final String finalFileUid = fileUid;
                
                partMergeTask.submit(() -> {
                    try {
                        log.info("开始合并文件: {}", finalSafeFileName);
                        long startTime = System.currentTimeMillis();
                        
                        // 创建输出流，指向最终文件路径（使用安全文件名）
                        FileOutputStream fileOutputStream = new FileOutputStream(finalFilePath + finalSafeFileName);

                        // 使用64KB缓冲区
                        byte[] buf = new byte[64 * 1024];
                        for (int i = 0; i < finalPartNum; i++) {
                            // 使用安全文件名查找分片
                            File partFile = new File(finalTempPath + "\\" + finalSafeFileName + "_" + i + ".part");
                            if (!partFile.exists()) {
                                log.error("分片文件不存在: {}", partFile.getAbsolutePath());
                                continue;
                            }
                            FileInputStream fileInputStream = new FileInputStream(partFile);
                            int length;
                            while ((length = fileInputStream.read(buf)) != -1) {
                                fileOutputStream.write(buf, 0, length);
                            }
                            fileInputStream.close();
                            
                            // 每500个分片打印一次合并进度
                            if ((i + 1) % 500 == 0) {
                                log.info("合并进度: {}/{}", i + 1, finalPartNum);
                            }
                        }
                        fileOutputStream.flush();
                        fileOutputStream.close();

                        long mergeTime = System.currentTimeMillis() - startTime;
                        log.info("文件合并完成，耗时: {}秒", mergeTime / 1000);

                        // === 清理临时文件 ===
                        log.info("开始清理临时文件...");
                        File tempDir = new File(finalTempPath);
                        for (int i = 0; i < finalPartNum; i++) {
                            new File(finalTempPath + "\\" + finalSafeFileName + "_" + i + ".part").delete();
                        }
                        String[] remainingFiles = tempDir.list();
                        if (remainingFiles == null || remainingFiles.length == 0) {
                            tempDir.delete();
                        }
                        
                        log.info("====== 文件[{}]处理完成 ======", finalSafeFileName);
                        
                    } catch (Exception e) {
                        log.error("文件合并失败: {}", fileName, e);
                    } finally {
                        // 清理状态记录
                        isMergePart.remove(finalFileUid);
                        uploadedPartsCounter.remove(finalFileUid);
                    }
                });
                
                log.info("合并任务已提交到线程池，当前请求返回");
            }

        } catch (Exception e) {
            log.error("分片[{}/{}]上传失败! 文件:{}, 错误:{}", partIndex, partNum, fileName, e.getMessage());
            // 上传失败时，计数器回退
            AtomicInteger counter = uploadedPartsCounter.get(fileUid);
            if (counter != null) {
                counter.decrementAndGet();
            }
            return ResultEntity.error(false, "单文件分片上传失败: " + e.getMessage());
        }
        // 返回当前成功上传的分片索引
        return ResultEntity.success(true, partIndex.toString());
    }

    /**
     * 多文件分片上传
     * <p>
     * 实现原理：
     * 1. 支持多个大文件同时进行分片上传
     * 2. 每个文件的分片存储在以各自fileUid命名的临时文件夹中（相互隔离）
     * 3. 当某个文件的所有分片上传完成后，异步提交到线程池进行合并
     * 4. 合并操作使用独立线程执行，不阻塞其他文件的上传
     * </p>
     * <p>
     * 与单文件分片上传的区别：
     * - 合并操作委托给线程池异步执行（PartMergeTaskExecutor）
     * - 支持多个文件并行处理
     * </p>
     *
     * @param filePart  当前上传的分片文件
     * @param partIndex 当前分片的索引（从0开始）
     * @param partNum   文件总分片数量
     * @param fileName  原始文件名
     * @param fileUid   文件唯一标识
     * @return ResultEntity<String> 返回分片索引和文件标识
     */
    @Override
    public ResultEntity<String> multipleFilePartUpload(MultipartFile filePart, Integer partIndex, Integer partNum, String fileName, String fileUid) {
        // 最终文件存储路径
        String filePath = System.getProperty("user.dir") + "\\file\\";
        // 临时分片存储路径
        String tempPath = filePath + "temp\\" + fileUid;
        File dir = new File(tempPath);
        if (!dir.exists()) dir.mkdirs();

        // 构建分片临时文件路径
        String tempFileNamePath = tempPath + "\\" + fileName + "_" + partIndex + ".part";
        try {
            // 保存分片文件到临时目录
            filePart.transferTo(new File(tempFileNamePath));

            // === 使用原子计数器记录已上传分片数（替代 listFiles()）===
            AtomicInteger counter = uploadedPartsCounter.computeIfAbsent(fileUid, k -> new AtomicInteger(0));
            int uploadedCount = counter.incrementAndGet();
            
            log.debug("文件[{}]分片上传进度: {}/{}", fileName, uploadedCount, partNum);

            // 检查是否所有分片都已上传完成
            if (uploadedCount == partNum) {
                // 并发控制：使用 putIfAbsent 原子操作
                if (isMergePart.putIfAbsent(fileUid, partNum) != null) {
                    return ResultEntity.success(partIndex.toString(), fileUid);
                }
                
                System.out.println(fileName + ":所有分片上传完成，预计总分片：" + partNum + "; 实际上传分片:" + uploadedCount);

                // 将合并任务提交到线程池异步执行
                // PartMergeTaskExecutor负责：按顺序合并分片 -> 删除临时文件
                Future<Integer> submit = partMergeTask.submit(new PartMergeTaskExecutor(filePath, tempPath, fileName, partNum));
                // get()会阻塞等待合并完成，返回合并后的文件总大小
                System.out.println("上传文件名:" + fileName + "; 总大小：" + submit.get());
                
                // 清理状态记录
                isMergePart.remove(fileUid);
                uploadedPartsCounter.remove(fileUid);
            }
        } catch (Exception e) {
            log.error("{}:多文件分片上传失败!", fileName, e);
            // 上传失败时，计数器回退
            AtomicInteger counter = uploadedPartsCounter.get(fileUid);
            if (counter != null) {
                counter.decrementAndGet();
            }
            return ResultEntity.error("", "多文件分片上传失败");
        }
        // 返回分片索引和文件标识，用于前端追踪上传状态
        return ResultEntity.success(partIndex.toString(), fileUid);
    }

    /**
     * 多文件(分片)秒传
     * <p>
     * 实现原理（秒传核心逻辑）：
     * 1. 前端在上传前计算每个分片的MD5值
     * 2. 调用checkDiskFile接口与服务器已有文件的MD5进行比对
     * 3. 服务器已存在的分片无需重新上传，只上传不存在的分片
     * 4. 合并时：已存在的分片从服务器原路径读取，新上传的分片从临时目录读取
     * </p>
     * <p>
     * 秒传优势：
     * - 大幅减少网络传输量（相同内容只传一次）
     * - 特别适合网盘类应用（相同文件用户间共享）
     * - 分片级别的秒传比文件级别更细粒度
     * </p>
     *
     * @param filePart  需要上传的分片文件（服务器不存在的分片）
     * @param fileInfo  当前分片的详细信息（JSON格式），包含文件名、分片索引、MD5等
     * @param fileOther 服务器已存在的分片信息列表（JSON数组），这些分片无需上传
     * @return ResultEntity<String> 返回分片索引和文件标识
     */
    @Override
    public ResultEntity<String> multipleFilePartFlashUpload(MultipartFile filePart, String fileInfo, String fileOther) {
        // 解析当前上传分片的信息
        DiskFileIndexVo upFileInfo = JSONObject.parseObject(fileInfo, DiskFileIndexVo.class);
        // 解析服务器已存在的分片列表（这些分片可以"秒传"）
        List<DiskFileIndexVo> notUpFileInfoList = JSON.parseArray(fileOther, DiskFileIndexVo.class);

        // 文件存储路径
        String filePath = System.getProperty("user.dir") + "\\file\\";
        // 临时分片存储路径
        // 生产环境建议：将分片持久化存储（而非临时），便于后续其他文件复用
        String tempPath = filePath + "temp\\" + upFileInfo.getFileUid();

        File dir = new File(tempPath);
        if (!dir.exists()) dir.mkdirs();

        // 构建临时分片文件路径
        String tempFileNamePath = tempPath + "\\" + upFileInfo.getFileName() + "_" + upFileInfo.getPartIndex() + ".part";

        try {
            // 保存当前上传的分片
            filePart.transferTo(new File(tempFileNamePath));

            // 过滤出当前文件的已存在分片（根据fileUid匹配）
            final List<DiskFileIndexVo> existingParts = notUpFileInfoList.stream().filter(e ->
                    upFileInfo.getFileUid().equals(e.getFileUid())).collect(Collectors.toList());

            // === 使用原子计数器记录已上传分片数 ===
            // 需要上传的分片数 = 总分片数 - 已存在分片数（秒传的分片）
            int needUploadCount = upFileInfo.getPartNum() - existingParts.size();
            
            AtomicInteger counter = uploadedPartsCounter.computeIfAbsent(upFileInfo.getFileUid(), k -> new AtomicInteger(0));
            int uploadedCount = counter.incrementAndGet();
            
            log.debug("文件[{}]秒传上传进度: {}/{}(需上传), 已存在分片:{}", 
                    upFileInfo.getFileName(), uploadedCount, needUploadCount, existingParts.size());

            // 判断是否可以开始合并：当已上传分片数等于需要上传的分片数时
            if (uploadedCount == needUploadCount) {
                // 并发控制
                if (isMergePart.putIfAbsent(upFileInfo.getFileUid(), needUploadCount) != null) {
                    return ResultEntity.success(upFileInfo.getPartIndex().toString(), upFileInfo.getFileUid());
                }
                
                System.out.println(upFileInfo.getFileName() + ":所有分片上传完成，预计总分片：" + upFileInfo.getPartNum()
                        + "; 实际上传分片:" + uploadedCount + "; 已存在分片数:" + existingParts.size());

                // 提交合并任务到线程池
                // PartMergeFlashTaskExecutor会智能地从不同位置读取分片：
                // - 新上传的分片：从临时目录读取
                // - 已存在的分片：从服务器原存储位置读取（通过fileIndex索引）
                Future<Integer> submit = partMergeTask.submit(
                        new PartMergeFlashTaskExecutor(filePath, upFileInfo, existingParts));
                
                // 清理状态记录
                isMergePart.remove(upFileInfo.getFileUid());
                uploadedPartsCounter.remove(upFileInfo.getFileUid());
            }
        } catch (Exception e) {
            log.error("{}:多文件(分片)秒传失败!", upFileInfo.getFileName(), e);
            // 上传失败时，计数器回退
            AtomicInteger counter = uploadedPartsCounter.get(upFileInfo.getFileUid());
            if (counter != null) {
                counter.decrementAndGet();
            }
            return ResultEntity.error("", "多文件(分片)秒传失败！");
        }
        // 返回分片索引和文件标识
        return ResultEntity.success(upFileInfo.getPartIndex().toString(), upFileInfo.getFileUid());
    }

    /**
     * 检测服务器已存在的文件分片（秒传预检接口）
     * <p>
     * 实现原理：
     * 1. 前端上传前先计算所有分片的MD5值，发送给服务器
     * 2. 服务器将这些MD5与已存在文件的MD5进行比对
     * 3. 返回所有匹配的分片信息（包含服务器上的文件路径索引）
     * 4. 前端收到后跳过这些分片的上传，实现"秒传"效果
     * </p>
     * <p>
     * 调用时机：在正式上传前调用，用于确定哪些分片需要真正上传
     * </p>
     *
     * @param upLoadFileListMd5 前端发送的待上传文件分片信息列表，包含每个分片的MD5值
     * @return ResultEntity<List<DiskFileIndexVo>> 服务器已存在的分片列表（带文件路径索引）
     */
    @Override
    public ResultEntity<List<DiskFileIndexVo>> checkDiskFile(List<DiskFileIndexVo> upLoadFileListMd5) {
        List<DiskFileIndexVo> notUploadFile;
        try {
            // 获取服务器已存在的所有文件MD5索引（启动时加载到内存）
            // 生产环境建议：存储到数据库或Redis，支持分布式查询
            List<DiskFileIndexVo> diskFileMd5IndexList = diskFileIndexVos;

            // 双重循环比对MD5值：
            // 外层遍历待上传的分片，内层遍历服务器已有分片
            // 匹配成功则设置fileIndex（服务器上的文件路径），用于后续合并时直接引用
            notUploadFile = upLoadFileListMd5.stream().filter(uf -> diskFileMd5IndexList.stream().anyMatch(
                    df -> {
                        if (df.getFileMd5().equals(uf.getFileMd5())) {
                            // 设置文件索引：指向服务器上已存在文件的路径
                            // 合并时直接从该路径读取，无需从临时目录读取
                            uf.setFileIndex(df.getFileName());
                            return true;
                        }
                        return false;
                    })).collect(Collectors.toList());

            log.info("过滤出不需要上传的文件分片:{}", notUploadFile);
        } catch (Exception e) {
            log.error("上传文件检测异常!", e);
            return ResultEntity.error("上传文件检测异常！");
        }
        return ResultEntity.success(notUploadFile);
    }

    /**
     * 检测文件上传进度（断点续传预检接口）
     * <p>
     * 实现原理：
     * 1. 前端在上传前（或恢复上传时）调用此接口
     * 2. 服务器根据文件MD5查询已上传成功的分片列表
     * 3. 前端收到后跳过这些分片，只上传未完成的部分
     * </p>
     * <p>
     * 断点续传场景：
     * - 网络中断后重新上传
     * - 浏览器关闭后重新上传
     * - 上传暂停后继续上传
     * </p>
     *
     * @param pointFileIndexVo 文件信息，包含文件MD5（用于查询上传进度）
     * @return ResultEntity<PointFileIndexVo> 返回已上传的分片索引列表
     */
    @Override
    public ResultEntity<PointFileIndexVo> checkUploadFileIndex(PointFileIndexVo pointFileIndexVo) {
        try {
            // 根据文件MD5获取已上传成功的分片索引列表
            // uploadProgress是内存Map，生产环境建议使用Redis持久化
            List<String> list = uploadProgress.get(pointFileIndexVo.getFileMd5());
            if (list == null) list = new ArrayList<>();
            // 将已上传的分片列表设置到返回对象中
            pointFileIndexVo.setParts(list);
            System.out.println("已上传部分：" + list);
            return ResultEntity.success(pointFileIndexVo);
        } catch (Exception e) {
            log.error("上传文件检测异常!", e);
            return ResultEntity.error("上传文件检测异常！");
        }
    }

    /**
     * 单文件(分片)断点续传上传
     * <p>
     * 实现原理：
     * 1. 每个分片上传成功后，记录到uploadProgress（以文件MD5为key）
     * 2. 如果上传中断，前端调用checkUploadFileIndex获取已上传的分片列表
     * 3. 前端跳过已上传的分片，只上传剩余部分
     * 4. 全部分片上传完成后，执行合并并清理进度记录
     * </p>
     * <p>
     * 与普通分片上传的区别：
     * - 使用文件MD5（而非fileUid）作为标识，保证同一文件多次上传可复用进度
     * - 每次上传成功后记录分片进度到uploadProgress
     * - 合并完成后清理进度记录
     * </p>
     *
     * @param filePart 需要上传的分片文件
     * @param fileInfo 分片文件信息（JSON格式），包含文件MD5、文件名、分片索引、总分片数等
     * @return ResultEntity<String> 返回文件MD5和分片索引
     */
    @Override
    public ResultEntity<String> singleFilePartPointUpload(MultipartFile filePart, String fileInfo) {
        // 解析分片信息
        PointFileIndexVo pointFileIndexVo = JSONObject.parseObject(fileInfo, PointFileIndexVo.class);
        String fileMd5 = pointFileIndexVo.getFileMd5();
        Integer partNum = pointFileIndexVo.getPartNum();
        String fileName = pointFileIndexVo.getFileName();

        // 文件存储路径
        String filePath = System.getProperty("user.dir") + "\\file\\";
        // 临时分片路径（使用文件MD5作为文件夹名，确保相同文件的分片归类到一起）
        String tempPath = filePath + "temp\\" + fileMd5;
        File dir = new File(tempPath);
        if (!dir.exists()) dir.mkdirs();

        // 构建分片临时文件路径
        String tempFileNamePath = tempPath + "\\" + fileName + "_" + pointFileIndexVo.getPartIndex() + ".part";
        try {
            // 保存分片文件到临时目录
            filePart.transferTo(new File(tempFileNamePath));

            // === 记录上传进度（断点续传核心逻辑）===
            // 使用线程安全的方式更新进度列表
            uploadProgress.computeIfAbsent(fileMd5, k -> Collections.synchronizedList(new ArrayList<>()))
                    .add(pointFileIndexVo.getPartIndex().toString());

            // === 使用原子计数器记录已上传分片数（替代 listFiles()）===
            AtomicInteger counter = uploadedPartsCounter.computeIfAbsent(fileMd5, k -> new AtomicInteger(0));
            int uploadedCount = counter.incrementAndGet();
            
            log.debug("文件[{}]断点续传进度: {}/{}", fileName, uploadedCount, partNum);

            // 使用计数器判断是否所有分片都已上传
            if (uploadedCount == partNum) {
                // === 所有分片上传完成，开始合并 ===

                // 并发控制
                if (isMergePart.putIfAbsent(fileMd5, partNum) != null) {
                    return ResultEntity.success(fileMd5, pointFileIndexVo.getPartIndex().toString());
                }
                
                System.out.println("所有分片上传完成，预计总分片：" + partNum + "; 实际上传分片:" + uploadedCount);

                // 创建最终文件输出流
                FileOutputStream fileOutputStream = new FileOutputStream(filePath + fileName);

                // 按顺序合并所有分片，使用64KB缓冲区
                byte[] buf = new byte[64 * 1024];  // 64KB缓冲区
                for (int i = 0; i < partNum; i++) {
                    FileInputStream fileInputStream = new FileInputStream(tempPath + "\\" + fileName + "_" + i + ".part");
                    int length;
                    // 读取分片数据并写入最终文件
                    while ((length = fileInputStream.read(buf)) != -1) {
                        fileOutputStream.write(buf, 0, length);
                    }
                    fileInputStream.close();
                }
                fileOutputStream.flush();
                fileOutputStream.close();

                // === 清理临时文件 ===
                File tempDir = new File(tempPath);
                for (int i = 0; i < partNum; i++) {
                    new File(tempPath + "\\" + fileName + "_" + i + ".part").delete();
                }
                // 删除临时文件夹
                String[] remainingFiles = tempDir.list();
                if (remainingFiles == null || remainingFiles.length == 0) {
                    tempDir.delete();
                }

                // 清理所有状态记录
                isMergePart.remove(fileMd5);
                uploadedPartsCounter.remove(fileMd5);
                uploadProgress.remove(fileMd5);
                
                log.info("文件[{}]断点续传合并完成", fileName);
            }

        } catch (Exception e) {
            log.error("单文件分片上传失败!", e);
            // 上传失败时，计数器回退
            AtomicInteger counter = uploadedPartsCounter.get(fileMd5);
            if (counter != null) {
                counter.decrementAndGet();
            }
            return ResultEntity.error(fileMd5, "单文件分片上传失败");
        }
        // 返回文件MD5和分片索引，用于前端追踪和校验
        return ResultEntity.success(fileMd5, pointFileIndexVo.getPartIndex().toString());
    }

    /**
     * 初始化服务器已存在文件的MD5索引（Spring Bean，应用启动时执行）
     * <p>
     * 实现原理：
     * 1. 扫描服务器指定目录下的所有文件
     * 2. 计算每个文件的MD5值
     * 3. 将文件名和MD5值的映射关系缓存到内存中
     * 4. 用于秒传功能的MD5比对
     * </p>
     * <p>
     * 生产环境优化建议：
     * - 文件上传成功后，将MD5值存入数据库或Redis
     * - 查询时直接从数据库/Redis读取，避免每次计算MD5
     * - 当前实现在启动时遍历计算MD5，文件较多时启动会较慢
     * </p>
     *
     * @return List<DiskFileIndexVo> 文件索引列表（文件名 + MD5值）
     * @throws Exception 文件读取异常
     */
    @Bean
    private List<DiskFileIndexVo> getDiskFileMd5Index() throws Exception {
        // 秒传文件分片存储路径（用于存储可复用的分片文件）
        String filePath = System.getProperty("user.dir") + "\\file\\part\\";
        File saveFileDir = new File(filePath);
        // 如果目录不存在则创建
        if (!saveFileDir.exists()) saveFileDir.mkdirs();

        List<DiskFileIndexVo> diskFileIndexVoList = new ArrayList<>();
        File[] listFiles = saveFileDir.listFiles();
        // 空目录直接返回空列表
        if (listFiles == null) return diskFileIndexVoList;

        // 遍历目录下所有文件，计算MD5并建立索引
        for (File listFile : listFiles) {
            String fileName = listFile.getName();
            FileInputStream fileInputStream = new FileInputStream(filePath + fileName);
            // 使用Spring提供的DigestUtils计算MD5（底层使用MessageDigest）
            String md5DigestAsHex = DigestUtils.md5DigestAsHex(fileInputStream);

            // 构建文件索引对象
            DiskFileIndexVo diskFileIndexVo = new DiskFileIndexVo();
            diskFileIndexVo.setFileName(fileName);   // 文件名（同时作为文件路径索引）
            diskFileIndexVo.setFileMd5(md5DigestAsHex);  // 文件MD5值
            diskFileIndexVoList.add(diskFileIndexVo);
            fileInputStream.close();  // 关闭流，释放资源
        }

        // 将索引列表缓存到静态变量，供checkDiskFile方法使用
        diskFileIndexVos = diskFileIndexVoList;
        log.info("服务器磁盘所有文件 {}", diskFileIndexVoList);
        return diskFileIndexVoList;
    }

    /**
     * 获取文件上传状态（用于诊断排查问题）
     * 
     * @param fileUid 文件唯一标识
     * @return 包含上传状态的详细信息
     */
    @Override
    public Map<String, Object> getUploadStatus(String fileUid) {
        Map<String, Object> status = new HashMap<>();
        
        // 1. 检查计数器状态
        AtomicInteger counter = uploadedPartsCounter.get(fileUid);
        status.put("counterValue", counter != null ? counter.get() : "未找到计数器");
        
        // 2. 检查是否正在合并
        Integer mergeStatus = isMergePart.get(fileUid);
        status.put("isMerging", mergeStatus != null);
        status.put("mergeTotalParts", mergeStatus);
        
        // 3. 检查临时目录实际文件数量
        String tempPath = System.getProperty("user.dir") + "\\file\\temp\\" + fileUid;
        File tempDir = new File(tempPath);
        status.put("tempDirExists", tempDir.exists());
        if (tempDir.exists()) {
            String[] files = tempDir.list();
            status.put("actualFilesInTempDir", files != null ? files.length : 0);
            // 列出前10个文件名（用于调试）
            if (files != null && files.length > 0) {
                List<String> sampleFiles = new ArrayList<>();
                for (int i = 0; i < Math.min(10, files.length); i++) {
                    sampleFiles.add(files[i]);
                }
                status.put("sampleFiles", sampleFiles);
            }
        }
        
        // 4. 线程池状态
        status.put("threadPoolActiveCount", partMergeTask.getActiveCount());
        status.put("threadPoolQueueSize", partMergeTask.getQueue().size());
        status.put("threadPoolCompletedTasks", partMergeTask.getCompletedTaskCount());
        
        log.info("诊断信息 - fileUid: {}, 状态: {}", fileUid, status);
        return status;
    }
}
