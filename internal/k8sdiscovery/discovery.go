// Package k8sdiscovery 通过 discovery.k8s.io/v1 EndpointSlice 发现 Kubernetes 中的 Worker 实例，
// 并把聚合后的期望集合交给现有 workerregistry.Registry。
//
// 边界与所有权：
//   - 只监听调用方指定的 namespace 与 Service；默认静态配置不进入本包；
//   - 使用 client-go typed discovery client 与专用 EndpointSlice SharedInformer，等待缓存同步；
//   - Add/Update/Delete 回调只发送容量为 1 的合并通知，不解析对象、不拨号、不调用 Registry；
//   - 唯一协调循环从 informer 缓存全量聚合，失败时按有界退避自动重试，不依赖下一次事件；
//   - 连接、健康探测、容量预留与回收完全复用 Registry/Scheduler/Prober，本包不另建实例账目；
//   - 仅支持 IPv4 与命名端口（默认由配置指定）；异常数据保守跳过并计入诊断计数。
package k8sdiscovery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/workerregistry"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	discoveryv1client "k8s.io/client-go/kubernetes/typed/discovery/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

const (
	// DefaultSyncTimeout 是启动等待 EndpointSlice informer 缓存同步的默认上限。
	DefaultSyncTimeout = 30 * time.Second
	// defaultRetryInitial 与 defaultRetryMax 限定协调失败后的指数退避区间。
	defaultRetryInitial = 200 * time.Millisecond
	defaultRetryMax     = 2 * time.Second
)

// Reconciler 是发现器唯一需要的下游能力，生产环境由 *workerregistry.Registry 实现。
type Reconciler interface {
	Reconcile(desired []workerregistry.Instance) error
}

// Config 保存 EndpointSlice 发现参数。除 Client 外均为必填或由调用方明确提供。
type Config struct {
	// Namespace 是监听 EndpointSlice 的命名空间。
	Namespace string
	// Service 是目标 Service 名称；List/Watch 通过 kubernetes.io/service-name 标签过滤。
	Service string
	// PortName 是 EndpointSlice 中必须存在的命名 TCP 端口，禁止依赖 Ports[0]。
	PortName string
	// Capacity 是每个已发现 Pod 注册到 Gateway 的并发容量。
	Capacity int
	// Reconciler 必填，负责幂等同步期望实例集合。
	Reconciler Reconciler
	// Client 可选；为 nil 时使用 InClusterConfig 创建 typed discovery client（仅测试注入假客户端）。
	Client discoveryv1client.DiscoveryV1Interface
	// SyncTimeout 是启动等待缓存同步的上限；<=0 时使用 DefaultSyncTimeout。
	SyncTimeout time.Duration
	// Logger 可选；为 nil 时丢弃日志。
	Logger *slog.Logger
}

// Discoverer 持有专用 EndpointSlice informer 与唯一协调循环。
type Discoverer struct {
	cfg      Config
	logger   *slog.Logger
	informer cache.SharedIndexInformer
	notify   chan struct{}
	stopCh   chan struct{}
	stopOnce sync.Once

	syncTimeout  time.Duration
	retryInitial time.Duration
	retryMax     time.Duration

	lifecycleMu sync.Mutex
	started     bool
	stopped     bool
	cancel      context.CancelFunc
	stopAfter   func() bool
	wg          sync.WaitGroup

	// lastApplied 仅由协调循环读写，用于只在期望集合变化时记录一条信息级日志。
	lastApplied string
}

// New 校验配置并构建发现器；Client 为空时要求进程运行在集群内。
// 返回后尚未启动 informer，调用方必须调用 Start(ctx) 并以 Stop() 结束生命周期。
func New(cfg Config) (*Discoverer, error) {
	if strings.TrimSpace(cfg.Namespace) == "" {
		return nil, errors.New("k8sdiscovery: namespace must not be empty")
	}
	if strings.TrimSpace(cfg.Service) == "" {
		return nil, errors.New("k8sdiscovery: service must not be empty")
	}
	if strings.TrimSpace(cfg.PortName) == "" {
		return nil, errors.New("k8sdiscovery: port name must not be empty")
	}
	if cfg.Capacity <= 0 {
		return nil, errors.New("k8sdiscovery: capacity must be positive")
	}
	if cfg.Reconciler == nil {
		return nil, errors.New("k8sdiscovery: reconciler must not be nil")
	}

	client := cfg.Client
	if client == nil {
		restCfg, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("k8sdiscovery: load in-cluster config: %w", err)
		}
		client, err = discoveryv1client.NewForConfig(restCfg)
		if err != nil {
			return nil, fmt.Errorf("k8sdiscovery: create typed discovery client: %w", err)
		}
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	syncTimeout := cfg.SyncTimeout
	if syncTimeout <= 0 {
		syncTimeout = DefaultSyncTimeout
	}

	// List/Watch 都通过 Service 名称标签过滤；协调时仍会重新核对 namespace 与标签。
	labelSelector := labels.Set{discoveryv1.LabelServiceName: cfg.Service}.AsSelector().String()
	lw := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
			options.LabelSelector = labelSelector
			return client.EndpointSlices(cfg.Namespace).List(ctx, options)
		},
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
			options.LabelSelector = labelSelector
			return client.EndpointSlices(cfg.Namespace).Watch(ctx, options)
		},
	}
	// 使用 client-go 官方包装保留对底层客户端的 WatchList 语义探测：
	// 真实 typed client 在支持的 API Server 上可使用 WatchList；fake client 显式不支持时回退到 List/Watch。
	listerWatcher := cache.ToListWatcherWithWatchListSemantics(lw, client)
	informer := cache.NewSharedIndexInformer(listerWatcher, &discoveryv1.EndpointSlice{}, 0, cache.Indexers{})
	d := &Discoverer{
		cfg:          cfg,
		logger:       logger,
		informer:     informer,
		notify:       make(chan struct{}, 1),
		stopCh:       make(chan struct{}),
		syncTimeout:  syncTimeout,
		retryInitial: defaultRetryInitial,
		retryMax:     defaultRetryMax,
	}
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: d.enqueue,
		UpdateFunc: func(_, newObj any) {
			d.enqueue(newObj)
		},
		DeleteFunc: d.enqueue,
	}); err != nil {
		return nil, fmt.Errorf("k8sdiscovery: add EndpointSlice event handler: %w", err)
	}
	return d, nil
}

// enqueue 是唯一的事件回调实现：只尝试写入容量为 1 的通知通道，永不阻塞。
// 对象内容（含 tombstone）不在这里解析；删除 tombstone 由协调循环读取缓存全量时的结果体现。
func (d *Discoverer) enqueue(_ any) {
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

// Start 启动 informer 并等待缓存同步，成功后启动后台协调循环并立即全量协调一次。
// 同步受 ctx 与 SyncTimeout 的较早者约束；失败时停止 informer 并返回可诊断错误，不遗留监听协程。
// 返回后调用方必须调用 Stop()，实际停机时会取消 informer 与协调循环。
func (d *Discoverer) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	d.lifecycleMu.Lock()
	if d.started {
		d.lifecycleMu.Unlock()
		return errors.New("k8sdiscovery: already started")
	}
	if d.stopped {
		d.lifecycleMu.Unlock()
		return errors.New("k8sdiscovery: stopped")
	}
	d.started = true
	runCtx, cancel := context.WithCancel(ctx)
	d.cancel = cancel
	d.stopAfter = context.AfterFunc(runCtx, d.stopInformer)
	// 预留给 informer 与协调循环；在释放生命周期锁前完成 Add，避免与 Stop 的 Wait 竞争。
	d.wg.Add(2)
	d.lifecycleMu.Unlock()

	go func() {
		defer d.wg.Done()
		d.informer.Run(d.stopCh)
	}()

	syncCtx, cancelSync := context.WithTimeout(runCtx, d.syncTimeout)
	defer cancelSync()
	synced := cache.WaitForCacheSync(syncCtx.Done(), d.informer.HasSynced)
	if !synced || runCtx.Err() != nil {
		// 必须在清理前保存原始原因：后续 cancel() 会把 runCtx.Err() 改写为 context.Canceled，
		// 若清理后再读取，同步超时会被误归因为父 Context 取消。syncCtx 由 runCtx 派生，
		// 父 Context 的取消/截止时间优先级高于本地同步超时。
		parentErr := runCtx.Err()
		syncErr := syncCtx.Err()
		// 协调循环尚未启动，归还其预留计数；取消 runCtx 并停止 informer 后等待监听协程退出。
		d.wg.Done()
		cancel()
		d.stopInformer()
		d.wg.Wait()
		if parentErr != nil {
			return fmt.Errorf("k8sdiscovery: wait for EndpointSlice cache sync: parent context ended: %w", parentErr)
		}
		if syncErr != nil {
			return fmt.Errorf("k8sdiscovery: wait for EndpointSlice cache sync timed out after %s: %w", d.syncTimeout, syncErr)
		}
		return fmt.Errorf("k8sdiscovery: wait for EndpointSlice cache sync aborted after %s", d.syncTimeout)
	}

	go func() {
		defer d.wg.Done()
		d.runCoordinator(runCtx)
	}()
	return nil
}

// Stop 取消发现上下文、停止 informer 并等待协调循环退出；可安全重复调用。
// 若协调循环正在执行 Registry.Reconcile，Stop 会等待该次调用返回，确保停机后不再注册新实例。
func (d *Discoverer) Stop() {
	d.lifecycleMu.Lock()
	d.stopped = true
	cancel := d.cancel
	stopAfter := d.stopAfter
	d.lifecycleMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if stopAfter != nil {
		stopAfter()
	}
	d.stopInformer()
	d.wg.Wait()
}

func (d *Discoverer) stopInformer() {
	d.stopOnce.Do(func() { close(d.stopCh) })
}

// runCoordinator 是唯一的后台协调循环：每次从 informer 缓存全量聚合后调用 Registry.Reconcile。
// 成功时重置退避并等待下一次合并通知；失败时按有界指数退避自动重试，不等待外部事件。
// ctx 取消、或 Registry 已停止（ErrStopped）时退出。
func (d *Discoverer) runCoordinator(ctx context.Context) {
	backoff := d.retryInitial
	for {
		if ctx.Err() != nil {
			return
		}
		instances, skipped, err := d.reconcile()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, workerregistry.ErrStopped) {
				return
			}
			d.logger.Warn("k8s discovery reconcile failed, retrying",
				"namespace", d.cfg.Namespace,
				"service", d.cfg.Service,
				"err", err,
				"retry_in", backoff.String(),
			)
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			if backoff < d.retryMax {
				backoff *= 2
				if backoff > d.retryMax {
					backoff = d.retryMax
				}
			}
			continue
		}
		backoff = d.retryInitial
		sig := instanceSetSignature(instances)
		if sig != d.lastApplied {
			d.logger.Info("worker instances reconciled from EndpointSlices",
				"namespace", d.cfg.Namespace,
				"service", d.cfg.Service,
				"port_name", d.cfg.PortName,
				"instances", len(instances),
				"skipped_endpoints", skipped,
			)
			d.lastApplied = sig
		}
		select {
		case <-ctx.Done():
			return
		case <-d.notify:
		}
	}
}

func (d *Discoverer) reconcile() ([]workerregistry.Instance, int, error) {
	objects := d.informer.GetIndexer().List()
	slices := make([]*discoveryv1.EndpointSlice, 0, len(objects))
	for _, obj := range objects {
		if slice, ok := obj.(*discoveryv1.EndpointSlice); ok {
			slices = append(slices, slice)
		}
	}
	instances, skipped := collectInstances(slices, d.cfg.Namespace, d.cfg.Service, d.cfg.PortName, d.cfg.Capacity)
	if err := d.cfg.Reconciler.Reconcile(instances); err != nil {
		return nil, 0, err
	}
	return instances, skipped, nil
}

// instanceSetSignature 生成稳定的期望集合签名，仅用于判断是否需要输出变化日志。
func instanceSetSignature(instances []workerregistry.Instance) string {
	var b strings.Builder
	for _, inst := range instances {
		b.WriteString(inst.ID)
		b.WriteByte('=')
		b.WriteString(inst.Addr)
		b.WriteByte('#')
		b.WriteString(strconv.Itoa(inst.Capacity))
		b.WriteByte(';')
	}
	return b.String()
}
