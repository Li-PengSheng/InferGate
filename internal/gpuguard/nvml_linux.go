//go:build linux && cgo

package gpuguard

/*
#cgo linux LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdlib.h>

typedef void* infergate_nvml_device_t;

// infergate_nvml_memory 与 NVIDIA NVML 稳定 ABI 结构体 nvmlMemory_t 逐字段对齐。
struct infergate_nvml_memory {
	unsigned long long total;
	unsigned long long free;
	unsigned long long used;
};

typedef int (*infergate_nvml_init_fn)(void);
typedef int (*infergate_nvml_shutdown_fn)(void);
typedef int (*infergate_nvml_get_by_uuid_fn)(const char*, infergate_nvml_device_t*);
typedef int (*infergate_nvml_get_mem_fn)(infergate_nvml_device_t, struct infergate_nvml_memory*);
typedef const char* (*infergate_nvml_err_str_fn)(int);

struct infergate_nvml_api {
	void* lib;
	infergate_nvml_init_fn init;
	infergate_nvml_shutdown_fn shutdown;
	infergate_nvml_get_by_uuid_fn get_by_uuid;
	infergate_nvml_get_mem_fn get_mem;
	infergate_nvml_err_str_fn err_str;
};

static int infergate_nvml_load(struct infergate_nvml_api* api) {
	api->lib = dlopen("libnvidia-ml.so.1", RTLD_LAZY | RTLD_LOCAL);
	if (api->lib == NULL) {
		return -1;
	}
	api->init = (infergate_nvml_init_fn)dlsym(api->lib, "nvmlInit_v2");
	api->shutdown = (infergate_nvml_shutdown_fn)dlsym(api->lib, "nvmlShutdown");
	api->get_by_uuid = (infergate_nvml_get_by_uuid_fn)dlsym(api->lib, "nvmlDeviceGetHandleByUUID");
	api->get_mem = (infergate_nvml_get_mem_fn)dlsym(api->lib, "nvmlDeviceGetMemoryInfo");
	api->err_str = (infergate_nvml_err_str_fn)dlsym(api->lib, "nvmlErrorString");
	if (api->init == NULL || api->shutdown == NULL || api->get_by_uuid == NULL || api->get_mem == NULL) {
		dlclose(api->lib);
		api->lib = NULL;
		return -2;
	}
	return 0;
}

static int infergate_nvml_call_init(struct infergate_nvml_api* api) {
	return api->init();
}

static int infergate_nvml_call_shutdown(struct infergate_nvml_api* api) {
	return api->shutdown();
}

static int infergate_nvml_call_get_by_uuid(struct infergate_nvml_api* api, const char* uuid, infergate_nvml_device_t* dev) {
	return api->get_by_uuid(uuid, dev);
}

static int infergate_nvml_call_get_mem(struct infergate_nvml_api* api, infergate_nvml_device_t dev, struct infergate_nvml_memory* mem) {
	return api->get_mem(dev, mem);
}

static const char* infergate_nvml_call_err_str(struct infergate_nvml_api* api, int rc) {
	if (api->err_str == NULL) {
		return "unknown nvml error";
	}
	const char* s = api->err_str(rc);
	return s != NULL ? s : "unknown nvml error";
}

static void infergate_nvml_unload(struct infergate_nvml_api* api) {
	if (api->lib != NULL) {
		dlclose(api->lib);
		api->lib = NULL;
	}
}
*/
import "C"

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unsafe"
)

// nvmlReader 通过运行时动态加载 libnvidia-ml.so.1 读取指定 GPU UUID 的显存占用。
//
// 为什么采用 dlopen 而非静态链接或重型第三方 CGO 包：
//   - 无 NVIDIA 驱动与 CUDA 头文件的开发机（如 Intel 核显 WSL）及 GitHub Actions Ubuntu CI
//     无需安装任何 NVIDIA SDK 即可零依赖编译运行；
//   - 仅调用 5 个十余年 ABI 稳定的核心 C 符号，严格按 nvmlDeviceGetHandleByUUID 绑定设备，
//     绝不静默回退到 GPU 0；
//   - 注意：nvmlDeviceGetMemoryInfo 为同步 C 调用，底层不提供可中断取消令牌；
//     停机时由上层 Sampler 取消后续采样并施加有界 Wait 预算，避免无期限挂起。
type nvmlReader struct {
	mu     sync.Mutex
	api    C.struct_infergate_nvml_api
	device C.infergate_nvml_device_t
	closed bool
}

// NewNVMLReader 动态加载 libnvidia-ml.so.1，初始化 NVML 并显式绑定到目标 GPU UUID。
// 缺少驱动库、初始化失败或找不到该 UUID 时立即清理句柄并返回包含 ErrNVMLUnavailable 的错误。
func NewNVMLReader(uuid string) (Reader, error) {
	if strings.TrimSpace(uuid) == "" {
		return nil, fmt.Errorf("%w: gpu uuid must not be empty", ErrNVMLUnavailable)
	}

	r := &nvmlReader{}
	if rc := C.infergate_nvml_load(&r.api); rc != 0 {
		return nil, fmt.Errorf("%w: load libnvidia-ml.so.1 failed (code=%d)", ErrNVMLUnavailable, int(rc))
	}

	if rc := C.infergate_nvml_call_init(&r.api); rc != 0 {
		msg := C.GoString(C.infergate_nvml_call_err_str(&r.api, rc))
		C.infergate_nvml_unload(&r.api)
		return nil, fmt.Errorf("%w: nvmlInit_v2 failed: %s", ErrNVMLUnavailable, msg)
	}

	cUUID := C.CString(uuid)
	defer C.free(unsafe.Pointer(cUUID))

	if rc := C.infergate_nvml_call_get_by_uuid(&r.api, cUUID, &r.device); rc != 0 {
		msg := C.GoString(C.infergate_nvml_call_err_str(&r.api, rc))
		_ = C.infergate_nvml_call_shutdown(&r.api)
		C.infergate_nvml_unload(&r.api)
		return nil, fmt.Errorf("%w: nvmlDeviceGetHandleByUUID failed: %s", ErrNVMLUnavailable, msg)
	}

	return r, nil
}

func (r *nvmlReader) ReadMemory(ctx context.Context) (Sample, error) {
	if err := ctx.Err(); err != nil {
		return Sample{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return Sample{}, errors.New("nvml reader is closed")
	}

	var mem C.struct_infergate_nvml_memory
	if rc := C.infergate_nvml_call_get_mem(&r.api, r.device, &mem); rc != 0 {
		msg := C.GoString(C.infergate_nvml_call_err_str(&r.api, rc))
		return Sample{}, fmt.Errorf("nvmlDeviceGetMemoryInfo failed: %s", msg)
	}

	sample := Sample{
		UsedBytes:  uint64(mem.used),
		TotalBytes: uint64(mem.total),
	}
	if err := sample.Validate(); err != nil {
		return Sample{}, err
	}
	return sample, nil
}

func (r *nvmlReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true

	var err error
	if rc := C.infergate_nvml_call_shutdown(&r.api); rc != 0 {
		msg := C.GoString(C.infergate_nvml_call_err_str(&r.api, rc))
		err = fmt.Errorf("nvmlShutdown failed: %s", msg)
	}
	C.infergate_nvml_unload(&r.api)
	return err
}
