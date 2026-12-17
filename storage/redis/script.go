package redis

import "embed"

//go:embed scripts/*.lua
var luaScripts embed.FS

var (
	markDeletionScript     = mustReadLuaScript("scripts/mark_deletion.lua")
	backfillDocumentScript = mustReadLuaScript("scripts/backfill_document.lua")
	deleteDocumentScript   = mustReadLuaScript("scripts/delete_document.lua")
	expireDocumentScript   = mustReadLuaScript("scripts/expire_document.lua")
	findDocumentScript     = mustReadLuaScript("scripts/find_document.lua")
	lockRecordScript       = mustReadLuaScript("scripts/lock_record.lua")
	readRevisionScript     = mustReadLuaScript("scripts/read_revision.lua")
	unlockRecordScript     = mustReadLuaScript("scripts/unlock_record.lua")
	documentPatch          = mustReadLuaScript("scripts/document_patch.lua") + "\n"
	updateDocumentScript   = documentPatch + mustReadLuaScript("scripts/update_document.lua")
	commitFusionScript     = documentPatch + mustReadLuaScript("scripts/commit_fusion.lua")
	confirmFusionScript    = mustReadLuaScript("scripts/confirm_fusion.lua")
	deleteFusionScript     = mustReadLuaScript("scripts/delete_fusion.lua")
	dirtyPageScript        = mustReadLuaScript("scripts/dirty_page.lua")
)

func mustReadLuaScript(name string) string {
	body, err := luaScripts.ReadFile(name)
	if err != nil {
		panic(err)
	}
	return string(body)
}
