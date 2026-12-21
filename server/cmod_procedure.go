package server

import (
	"context"
	"errors"
	"fmt"

	framework "github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/txn"
	writebackmodule "github.com/ngnl47/tx/modules/writeback"
)

// CModProcedureContext 是 WriteBack 组件可见的窄运行时边界。
// 组件不能取得 Server、装配清单或其他 CMod 的生命周期所有权。
type CModProcedureContext interface {
	// Tasks 返回 CModProcedure 子生命周期的后台任务入口。
	Tasks() lifecycle.Tasks
	// Storage 返回框架管理的文档读写能力。
	Storage() Storage
	// WriteAdmission 返回按事务目标存储模式检查健康状态的写入闸门。
	WriteAdmission() writebackmodule.WriteAdmission
	// Executor 返回 CModProcedure 独占装配的单机事务执行器。
	Executor() txn.Executor
	// BindCommitParticipant 绑定唯一的事务提交参与者。
	BindCommitParticipant(txn.CommitParticipant) error
}

// CModProcedureWriteBack 接收成功事务的脏根对象，并管理延迟写回生命周期。
type CModProcedureWriteBack interface {
	ComponentSpec() ComponentSpec
	Validate(CModProcedureContext) error
	Start(CModProcedureContext) error
	Drain(context.Context) error
	Stop(context.Context) error
}

// ProcedureRegistration 将独立 WriteBack 作为 procedure 的显式参数交给服务声明。
type ProcedureRegistration struct {
	kernel    framework.CMod
	writeBack CModProcedureWriteBack
}

// CModName 将 WriteBack 参数关联到事务模组。直接按名称选择 procedure 时使用同步 Fusion。
func (*ProcedureRegistration) CModName() string { return string(CModProcedure) }

// CModProcedureBuilder 组装显式使用 WriteBack 的单机事务能力。
type CModProcedureBuilder struct {
	writeBack CModProcedureWriteBack
}

// NewCModProcedureBuilder 创建 Procedure CMod Builder。
func NewCModProcedureBuilder() *CModProcedureBuilder {
	return &CModProcedureBuilder{}
}

// WriteBack 设置事务提交后负责登记和刷盘根对象的写回组件。
func (builder *CModProcedureBuilder) WriteBack(component CModProcedureWriteBack) *CModProcedureBuilder {
	if builder != nil {
		builder.writeBack = component
	}
	return builder
}

// Build 创建由 Server 管理生命周期的 CModProcedure。
func (builder *CModProcedureBuilder) Build() (*ProcedureRegistration, error) {
	if builder == nil {
		return nil, errors.New("server: CModProcedure builder is nil")
	}
	if isNil(builder.writeBack) {
		return nil, errors.New("server: CModProcedure writeback component is required")
	}

	frameworkBuilder := framework.NewProcedureBuilder().WriteBack(procedureWriteBackAdapter{component: builder.writeBack})
	kernel, err := frameworkBuilder.Build()
	if err != nil {
		return nil, fmt.Errorf("server: build CModProcedure: %w", err)
	}
	return &ProcedureRegistration{kernel: kernel, writeBack: builder.writeBack}, nil
}

type procedureWriteBackAdapter struct {
	component CModProcedureWriteBack
}

func (adapter procedureWriteBackAdapter) ComponentSpec() framework.ComponentSpec {
	return toFrameworkComponentSpec(adapter.component.ComponentSpec())
}

func (adapter procedureWriteBackAdapter) Validate(runtime framework.ProcedureContext) error {
	return adapter.component.Validate(procedureContextView{kernel: runtime})
}

func (adapter procedureWriteBackAdapter) Start(runtime framework.ProcedureContext) error {
	return adapter.component.Start(procedureContextView{kernel: runtime})
}

func (adapter procedureWriteBackAdapter) Drain(ctx context.Context) error {
	return adapter.component.Drain(ctx)
}

func (adapter procedureWriteBackAdapter) Stop(ctx context.Context) error {
	return adapter.component.Stop(ctx)
}

type procedureContextView struct {
	kernel framework.ProcedureContext
}

func (view procedureContextView) Tasks() lifecycle.Tasks { return view.kernel.Tasks() }
func (view procedureContextView) Storage() Storage       { return view.kernel.Storage() }
func (view procedureContextView) WriteAdmission() writebackmodule.WriteAdmission {
	return view.kernel.WriteAdmission()
}
func (view procedureContextView) Executor() txn.Executor { return view.kernel.Transaction() }
func (view procedureContextView) BindCommitParticipant(participant txn.CommitParticipant) error {
	return view.kernel.BindTransactionCommitParticipant(participant)
}

func toFrameworkComponentSpec(value ComponentSpec) framework.ComponentSpec {
	return framework.ComponentSpec{
		Role:       value.Role,
		Name:       value.Name,
		Optional:   value.Optional,
		Services:   append([]string(nil), value.Services...),
		Components: toFrameworkComponentSpecs(value.Components),
	}
}
