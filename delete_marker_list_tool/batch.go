package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
)

const (
	// scanStatusName 是每个桶目录里记录这一轮扫描结果的文件。
	scanStatusName = "scan_status.txt"

	// 桶目录里另外两个结果文件的名字，由 output.go 创建。
	deleteMarkersName = "delete_markers.txt"
	listFailedName    = "list_failed.txt"

	// scan_status.txt 只有下面两种内容。
	statusOK     = "ok"     // 扫完了，没有失败的列举请求
	statusFailed = "failed" // 扫完了，但有列举请求失败

	// 没有扫成（扫描前的检查没通过，或者查询多版本状态失败）不写 scan_status.txt，
	// 只在整批的日志里用它。
	statusNotScanned = "not_scanned"

	// 从来没有开启过多版本的桶不会有删除标记，工具跳过它。这个桶也不写 scan_status.txt，
	// 只在整批的日志和汇总里用 statusNoVersioning。
	statusNoVersioning = "no_versioning"

	// 补扫时，上一轮已经扫完（scan_status.txt 是 ok）的桶不再扫描，在整批的日志和
	// 汇总里记为 skipped。它算作完成。它的数字在上一轮的汇总里，这里不写数字：
	// 写成 0 会让人以为这个桶没有删除标记。
	statusSkipped = "skipped"

	// 查询多版本状态得到的四种结果。Enabled 和 Suspended 是存储返回的原样，
	// 另外两个是工具自己的叫法。
	versioningNeverEnabled = "never_enabled" // 从来没有开启过：应答里没有 Status
	versioningUnknown      = "unknown"       // 没查到：接口出错，或者应答里是别的内容

	// logTimeFormat 是 log 包默认的时间格式，整批日志的每一行以它开头。
	logTimeFormat = "2006/01/02 15:04:05"
)

// bucketResult 是一个桶这一轮的结果。
//
// 扫描过的桶带着它自己汇总里的六个数字，和它目录下 run.log 里 === summary === 那一块相同。
// 没扫成的桶带着原因 Err。ReasonLogged 为 true 表示这个原因已经写在整批日志的 versioning
// 那一行里了（查询多版本状态失败），于是告诉用户「没扫成」的那一行不再重复写它。
type bucketResult struct {
	Bucket         string
	Status         string
	Scanned        int64
	Versions       int64
	CommonPrefixes int64
	DeleteMarkers  int64 // 这一轮找到的删除标记数
	ListFailed     int64 // 这一轮失败的列举请求数
	TotalSec       float64
	Err            error
	ReasonLogged   bool
}

// numbers 把一个扫描过的桶自己汇总里的数字写在一行里。
func (r bucketResult) numbers() string {
	return fmt.Sprintf("scanned=%d versions=%d common_prefixes=%d delete_markers=%d list_failed=%d total_sec=%.2f",
		r.Scanned, r.Versions, r.CommonPrefixes, r.DeleteMarkers, r.ListFailed, r.TotalSec)
}

// logBatchf 往 w 写一行整批的日志：时间、一个空格、内容、换行。
func logBatchf(w io.Writer, format string, args ...any) {
	fmt.Fprintf(w, logTime()+" "+format+"\n", args...)
}

func logTime() string { return time.Now().Format(logTimeFormat) }

// accountLine 是整批日志里描述一个账户的那一行：序号、AK（SK 显示为 ***）和它的桶。
// 运行开头写一次，汇总里每个账户再写一次。
func accountLine(index int, a Account) string {
	return fmt.Sprintf("account=%d ak=%s sk=*** buckets=[%s]", index, a.AK, strings.Join(a.Buckets, ", "))
}

// errorOnOneLine 把错误信息里的换行换成空格：整批日志的一条记录只占一行。
func errorOnOneLine(err error) string {
	return strings.ReplaceAll(strings.ReplaceAll(err.Error(), "\r\n", " "), "\n", " ")
}

// isHTTPResponse 报告 err 是不是存储给出的应答（例如 403、404）。
// 没有得到应答时（存储地址连不上），SDK 也用同一个错误类型包起来，但里面的
// StatusCode 是 0：有应答时它不会是 0。
func isHTTPResponse(err error) bool {
	var re *awshttp.ResponseError
	return errors.As(err, &re) && re.Response != nil && re.Response.StatusCode != 0
}

// runBatch 按配置里的顺序逐个桶扫描（opts.OnlyBucket 非空时只有它），一个桶
// 做完才开始下一个。结果记在整批目录的 run.log 里。
//
// 检查某个桶时存储没有应答，立即返回那个错误：每个桶都会这样，继续没有意义。
// 全部扫完后只要有桶没有完成（没扫成，或者有列举请求失败），就返回一个错误，写明
// 有几个桶没完成。因为从来没有开启过多版本而跳过的桶算作完成。
func runBatch(cfg *Config, opts options, stdout, stderr io.Writer) error {
	buckets, err := cfg.buckets(opts.OnlyBucket)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.OutputDir, 0755); err != nil {
		return fmt.Errorf("mkdir output: %w", err)
	}
	// 整批的 run.log 先于任何桶的文件打开。
	runLog, err := os.OpenFile(filepath.Join(cfg.OutputDir, "run.log"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open run.log: %w", err)
	}
	defer runLog.Close()
	blog := io.MultiWriter(stdout, runLog)

	logBatchf(blog, "=== accounts ===")
	for i, a := range cfg.Accounts {
		logBatchf(blog, "%s", accountLine(i, a))
	}

	var results []bucketResult
	for _, bkt := range buckets {
		bucketDir := filepath.Join(cfg.OutputDir, bkt)
		var entries []RetryEntry
		if opts.ResumeDir != "" {
			var skip bool
			entries, skip, err = resumeBucket(bucketDir, cfg.ListType)
			if err != nil {
				return err
			}
			if skip {
				logBatchf(blog, "bucket=%s skipped", bkt)
				results = append(results, bucketResult{Bucket: bkt, Status: statusSkipped})
				continue
			}
		} else {
			// 从头扫描（没有给 -retry）：先删掉这个桶目录里上一轮的结果文件。
			// 带 -retry 是接着扫，上一轮扫到的结果要留着。
			if opts.RetryPath == "" {
				if err := clearBucketResults(bucketDir); err != nil {
					return err
				}
			}
			entries, err = resolveEntries(opts.Prefix, opts.RetryPath)
			if err != nil {
				return err
			}
		}
		logBatchf(blog, "bucket=%s start", bkt)
		res, err := scanBucket(cfg.forBucket(bkt), bkt, entries, blog, stdout, stderr)
		if err != nil {
			return err
		}
		switch res.Status {
		case statusOK:
			logBatchf(blog, "bucket=%s done %s", bkt, res.numbers())
		case statusFailed:
			logBatchf(blog, "bucket=%s failed %s", bkt, res.numbers())
		case statusNotScanned:
			// 检查桶没通过时在这里写原因；查询多版本状态失败时，原因已经在 versioning 那一行里。
			if res.ReasonLogged {
				logBatchf(blog, "bucket=%s not_scanned", bkt)
			} else {
				logBatchf(blog, "bucket=%s not_scanned err=%s", bkt, errorOnOneLine(res.Err))
			}
		}
		results = append(results, res)
	}

	logBatchf(blog, "=== batch summary ===")
	// 汇总按账户分组（用户 2026-12-16 定）：先写一行账户，和运行开头的那一行相同，
	// 再写这个账户下面的每个桶，然后是下一个账户。这样不用再打开桶的目录就能看清
	// 每个桶的结果：扫描过的桶带着它自己汇总里的数字，没扫成的桶带着原因。
	byBucket := make(map[string]bucketResult, len(results))
	for _, res := range results {
		byBucket[res.Bucket] = res
	}
	notOK := 0
	for i, a := range cfg.Accounts {
		headingWritten := false
		for _, bkt := range a.Buckets {
			res, inRun := byBucket[bkt]
			if !inRun {
				continue // -bkt 没有选中这个桶
			}
			if !headingWritten {
				logBatchf(blog, "%s", accountLine(i, a))
				headingWritten = true
			}
			switch res.Status {
			case statusOK, statusFailed:
				logBatchf(blog, "bucket=%s %s %s", res.Bucket, res.Status, res.numbers())
			case statusNotScanned:
				logBatchf(blog, "bucket=%s not_scanned err=%s", res.Bucket, errorOnOneLine(res.Err))
			default:
				logBatchf(blog, "bucket=%s %s", res.Bucket, res.Status)
			}
			// 因为没开启多版本而跳过的桶、上一轮已经扫完的桶，都算作完成：它们不需要再扫描。
			if res.Status != statusOK && res.Status != statusNoVersioning && res.Status != statusSkipped {
				notOK++
			}
		}
	}
	logBatchf(blog, "buckets=%d ok=%d not_ok=%d", len(results), len(results)-notOK, notOK)
	if notOK > 0 {
		return fmt.Errorf("%d of %d buckets are not ok; to finish them run again with -resume-dir %s", notOK, len(results), cfg.OutputDir)
	}
	return nil
}

// scanBucket 用 bcfg 扫描 bucket 一个桶。bcfg 是 Config.forBucket 为这个桶
// 准备好的配置：密钥是它所属账户的，输出目录是它自己的子目录。整批的日志写到 blog。
//
// 检查桶时出错分两种。存储给出了应答（例如 404、403）：这个桶没有扫成，返回
// statusNotScanned 和 nil，runBatch 接着扫下一个桶。存储没有应答：返回那个
// 错误，runBatch 整批停止。
//
// 检查通过之后先查多版本状态（versioningState）。从来没有开启过多版本的桶不会有
// 删除标记，直接跳过：不建结果文件，不写 scan_status.txt。
//
// 扫描结束、结果文件写到磁盘并关闭之后，把这一轮的结果写进 scan_status.txt。
func scanBucket(bcfg *Config, bucket string, entries []RetryEntry, blog io.Writer, stdout, stderr io.Writer) (bucketResult, error) {
	if err := os.MkdirAll(bcfg.OutputDir, 0755); err != nil {
		return bucketResult{}, fmt.Errorf("mkdir output: %w", err)
	}

	// run.log 第一个 open（对齐 chunked_check_tool/main.go:102-110）。
	runLog, err := os.OpenFile(filepath.Join(bcfg.OutputDir, "run.log"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return bucketResult{}, fmt.Errorf("open run.log: %w", err)
	}
	defer runLog.Close()
	mwOut := io.MultiWriter(stdout, runLog)
	mwErr := io.MultiWriter(stderr, runLog)

	// prefix 显示：单 prefix 直显；多个起点（-retry 和补扫都可能有）只显示数量，避免一行过长。
	prefixDisplay := entries[0].Prefix
	if len(entries) > 1 {
		prefixDisplay = fmt.Sprintf("(%d prefixes)", len(entries))
	}
	printConfigSnapshot(mwErr, bcfg, bucket, prefixDisplay)

	start := time.Now()

	ctx := context.Background()

	// 启动期创建并预检所有需要的 client——任一 BucketExists 出错都在这里处理。
	// mode 1 持 1 个 client（Endpoints[0]）；mode 2 持 len(Endpoints) 个（每个
	// endpoint 一个），worker 按 idx % N 取。
	nClients := 1
	if bcfg.ListType == 2 {
		nClients = len(bcfg.Endpoints)
	}
	clients := make([]*S3Client, 0, nClients)
	for i := 0; i < nClients; i++ {
		endpoint := bcfg.Endpoints[i%len(bcfg.Endpoints)]
		c, err := NewS3Client(bcfg, endpoint)
		if err != nil {
			return bucketResult{}, fmt.Errorf("create client for endpoint %s: %w", endpoint, err)
		}
		exists, err := c.BucketExists(ctx, bucket)
		if err != nil {
			if !isHTTPResponse(err) {
				return bucketResult{}, fmt.Errorf("bucket %s on endpoint %s: %w", bucket, endpoint, err)
			}
			fmt.Fprintf(mwErr, "bucket exists probe failed for endpoint %s: %v\n", endpoint, err)
			return bucketResult{Bucket: bucket, Status: statusNotScanned, Err: err}, nil
		}
		if !exists {
			err := fmt.Errorf("bucket %s does not exist (probed via %s)", bucket, endpoint)
			fmt.Fprintln(mwErr, "error:", err)
			return bucketResult{Bucket: bucket, Status: statusNotScanned, Err: err}, nil
		}
		clients = append(clients, c)
	}

	// 查多版本状态。只有从来没有开启过的桶可以跳过：暂停（Suspended）的桶里仍然有
	// 删除标记，不带版本号删除对象也还会产生删除标记。查不到时不跳过，照常扫描。
	versioning, versioningErr := versioningState(ctx, clients[0], bucket)
	fmt.Fprintf(mwOut, "versioning=%s\n", versioning)
	// 查到就写进整批的日志，不等这个桶扫完：一个桶可能要扫几个小时，中途被打断时
	// 这一轮的日志里也要有这个桶的查询结果。
	reason := ""
	if versioningErr != nil {
		reason = " err=" + errorOnOneLine(versioningErr)
	}
	logBatchf(blog, "bucket=%s versioning=%s%s", bucket, versioning, reason)
	if versioning == versioningNeverEnabled {
		return bucketResult{Bucket: bucket, Status: statusNoVersioning}, nil
	}
	if versioningErr != nil {
		// 查询失败（超时、没有权限、存储返回的内容不对等）：不扫描这个桶，按「没扫成」处理，
		// 和检查桶时出错一样：继续下一个桶，补扫时再查询。原因已经写在 versioning 那一行里。
		fmt.Fprintf(mwErr, "bucket %s: its versioning state could not be read, the bucket is not scanned: %v\n", bucket, versioningErr)
		return bucketResult{Bucket: bucket, Status: statusNotScanned, Err: versioningErr, ReasonLogged: true}, nil
	}

	out, err := NewOutput(bcfg, bucket)
	if err != nil {
		return bucketResult{}, err
	}

	var stats Stats
	progress := NewProgressPrinter(mwOut)
	progress.SetInterval(bcfg.ProgressInterval)
	stats.Latency.SetWindow(time.Duration(bcfg.LatencyWindowSec) * time.Second)
	for _, c := range clients {
		c.SetLatencyTracker(&stats.Latency)
	}
	// debug_log: true 时建 Debug-level slog logger 路由到 run.log + 终端，
	// 注入所有 S3Client 打每次请求的 marker（req/resp/err）。false 时不注入（nil），零成本静默。
	if bcfg.DebugLog {
		logger := slog.New(slog.NewTextHandler(mwErr, &slog.HandlerOptions{Level: slog.LevelDebug}))
		for _, c := range clients {
			c.SetLogger(logger)
		}
	}

	l := NewLister(bcfg, clients, out, &stats, progress)
	listErr := l.Run(ctx, bucket, entries)
	if listErr != nil {
		// 列举为什么停下，写出来。mode 1 遇到失败的列举请求就停下，原因以前由 run 直接
		// 返回给 main 打印，现在写在这里和桶的 run.log 里。
		fmt.Fprintf(mwErr, "bucket %s: the listing stopped: %v\n", bucket, listErr)
	}

	stats.SetTotalDuration(time.Since(start))
	out.FlushAndWait()
	// 结果先落到磁盘，再写 scan_status.txt：断电之后不会留下「状态是 ok、结果却不完整」
	// 的桶。结果写不进去时（比如磁盘满了）不能写 ok：scan_status.txt 在替结果的完整性
	// 作保证。
	resultsErr := out.Sync()
	if err := out.Close(); resultsErr == nil {
		resultsErr = err
	}

	stats.PrintSummary(mwOut)

	snap := stats.Snapshot()
	status, err := scanStatus(listErr, snap.ListFailed, resultsErr)
	if err != nil {
		return bucketResult{}, fmt.Errorf("bucket %s: %w", bucket, err)
	}
	if err := os.WriteFile(filepath.Join(bcfg.OutputDir, scanStatusName), []byte(status+"\n"), 0644); err != nil {
		return bucketResult{}, fmt.Errorf("write %s: %w", scanStatusName, err)
	}
	return bucketResult{
		Bucket:         bucket,
		Status:         status,
		Scanned:        snap.Scanned,
		Versions:       snap.Versions,
		CommonPrefixes: snap.CommonPrefixes,
		DeleteMarkers:  snap.DeleteMarkers,
		ListFailed:     snap.ListFailed,
		TotalSec:       snap.TotalSec,
	}, nil
}

// versioningState 查 bucket 的多版本状态。返回 "Enabled"、"Suspended"（存储返回的原样）、
// versioningNeverEnabled（应答里没有 Status：从来没有开启过），或者 versioningUnknown
// 加上一个说明原因的错误：接口出错（包括超时），或者应答里是工具不认识的内容。
// 返回 error 时，调用方不扫描这个桶，并把原因写进日志。
func versioningState(ctx context.Context, c *S3Client, bucket string) (string, error) {
	status, err := c.BucketVersioning(ctx, bucket)
	switch {
	case err != nil:
		return versioningUnknown, err
	case status == "":
		return versioningNeverEnabled, nil
	case status == "Enabled" || status == "Suspended":
		return status, nil
	}
	return versioningUnknown, fmt.Errorf("the storage answered with a versioning status of %q", status)
}

// scanStatus 决定一个桶这一轮的 scan_status.txt 写什么。
//
// 结果文件没有写好（resultsErr 非空）：什么都无法替结果作保证，返回这个错误，
// 不写 scan_status.txt。
// 有失败的列举请求：failed。失败的位置在 list_failed.txt 里，补扫可以从那里接着扫。
// 没有失败的列举请求，列举也没有返回错误：ok。
// 列举返回了错误，却没有失败的列举请求：这个错误不是列举失败（比如 mode 1 不能从
// 多个位置开始，列举根本没能开始），返回它。
func scanStatus(listErr error, listFailed int64, resultsErr error) (string, error) {
	if resultsErr != nil {
		return "", resultsErr
	}
	if listErr != nil && listFailed == 0 {
		return "", listErr
	}
	if listErr != nil || listFailed > 0 {
		return statusFailed, nil
	}
	return statusOK, nil
}

// removeFiles 删除 dir 里的这些文件。本来就不存在的跳过，其他错误包上文件名返回。
func removeFiles(dir string, names ...string) error {
	for _, name := range names {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove %s: %w", filepath.Join(dir, name), err)
		}
	}
	return nil
}

// clearBucketResults 删除 bucketDir 里上一轮的三个结果文件：scan_status.txt、
// list_failed.txt 和 delete_markers.txt。从头扫描一个桶之前调用，这样这个桶的结果
// 文件里只有这一轮扫到的内容。list_failed.log 是诊断记录，不删。
//
// 顺序有讲究：先删 scan_status.txt，最后删 delete_markers.txt。删除中途停下时
// （出错，或者进程被杀），目录里留下的是一个没有状态文件的桶，下一次补扫把它当作
// 没扫完，从头扫。反过来先删结果的话，可能留下一个状态是 ok、却没有结果的桶，
// 补扫会跳过它。
func clearBucketResults(bucketDir string) error {
	return removeFiles(bucketDir, scanStatusName, listFailedName, deleteMarkersName)
}

// resumeBucket 决定补扫时 bucketDir 这个桶怎么扫，返回扫描的起点 entries。
//
// scan_status.txt 是 ok：skip 为 true，这个桶不再扫。
//
// 是 failed，并且 list_failed.txt 存在而且不是空文件：entries 是文件里的失败位置，
// 补扫只从这些位置往后扫。这两个文件随即删除，补扫结束后留下的只有这一轮新的失败。
// 空文件不能当位置用：readRetryEntries 读一个空文件，得到的是「从整个桶的开头扫」。
//
// 其他情况，也就是 scan_status.txt 不存在、内容不是这两个词、是 failed 但没有
// list_failed.txt 或者它是空文件：这个桶这一轮没有扫完。删掉旧的结果文件，从头扫。
//
// 读出的位置是 listType 下的列举不能开始的（mode 1 不能从多个位置开始）时，返回
// 那个错误，桶目录里的文件一个都不动：失败的位置还在，等能接着扫的时候再用。
func resumeBucket(bucketDir string, listType int) (entries []RetryEntry, skip bool, err error) {
	statusPath := filepath.Join(bucketDir, scanStatusName)
	status, err := os.ReadFile(statusPath)
	if err != nil && !os.IsNotExist(err) {
		return nil, false, fmt.Errorf("read %s: %w", statusPath, err)
	}
	if string(status) == statusFailed+"\n" {
		failedPath := filepath.Join(bucketDir, listFailedName)
		if info, statErr := os.Stat(failedPath); statErr == nil && info.Size() > 0 {
			entries, err := readRetryEntries(failedPath)
			if err != nil {
				return nil, false, err
			}
			if err := checkEntries(listType, entries); err != nil {
				return nil, false, err
			}
			return entries, false, removeFiles(bucketDir, listFailedName, scanStatusName)
		}
	}
	if string(status) == statusOK+"\n" {
		return nil, true, nil
	}
	if err := clearBucketResults(bucketDir); err != nil {
		return nil, false, err
	}
	return []RetryEntry{{Prefix: ""}}, false, nil
}
