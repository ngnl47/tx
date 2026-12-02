package bon

import (
	"fmt"
	"reflect"
)

// errTypedFallback 不对外返回；重读通用路径以保留重复字段和失败赋值语义。
var errTypedFallback = fmt.Errorf("bon: use generic assignment")

func (reader *reader) readContainerCount(kind byte) (int, error) {
	count, err := reader.readNatural()
	if err != nil {
		return 0, err
	}
	minimum, name := 1, "array"
	if kind == typeDocument {
		minimum, name = 3, "document"
	}
	if count > reader.remaining()/minimum {
		return 0, fmt.Errorf("bon: %s length %d exceeds remaining payload", name, count)
	}
	return count, nil
}

// readInto 只写未公开的临时结果，标量和动态值复用原有读取与转换规则。
func (reader *reader) readInto(destination reflect.Value, depth int) error {
	if reader.remaining() == 0 {
		return errTypedFallback
	}
	kind := reader.bytes[reader.pos]
	if kind == typeNull {
		reader.pos++
		destination.SetZero()
		return nil
	}
	for destination.Kind() == reflect.Pointer {
		if destination.IsNil() {
			destination.Set(reflect.New(destination.Type().Elem()))
		}
		destination = destination.Elem()
	}
	typedDocument := kind == typeDocument && destination.Type() != timeType && (destination.Kind() == reflect.Struct || destination.Kind() == reflect.Map)
	typedArray := kind == typeArray && (destination.Kind() == reflect.Slice && destination.Type().Elem().Kind() != reflect.Uint8 || destination.Kind() == reflect.Array)
	if !typedDocument && !typedArray {
		value, err := reader.readValueAtDepth(depth)
		if err != nil {
			return err
		}
		return assignValue(destination, value)
	}
	if depth >= maxContainerDepth {
		return errTypedFallback
	}
	reader.pos++
	count, err := reader.readContainerCount(kind)
	if err != nil {
		return err
	}
	if typedArray {
		if destination.Kind() == reflect.Slice {
			destination.Set(reflect.MakeSlice(destination.Type(), count, count))
		} else if destination.Len() != count {
			return errTypedFallback
		}
		for i := 0; i < count; i++ {
			if err := reader.readInto(destination.Index(i), depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	seen := make(map[string]struct{}, count)
	var meta *structMeta
	if destination.Kind() == reflect.Struct {
		meta = cachedStructMeta(destination.Type())
	} else {
		destination.Set(reflect.MakeMapWithSize(destination.Type(), count))
	}
	for i := 0; i < count; i++ {
		key, err := reader.readValueAtDepth(depth + 1)
		if err != nil {
			return err
		}
		name, ok := key.(string)
		if !ok {
			return errTypedFallback
		}
		if _, exists := seen[name]; exists {
			return errTypedFallback
		}
		seen[name] = struct{}{}
		if meta != nil {
			definition, ok := meta.byName[name]
			if !ok {
				// 未知字段仍按原生解析校验，字符串继续进入同一引用表。
				if _, err := reader.readValueAtDepth(depth + 1); err != nil {
					return err
				}
				continue
			}
			field, ok := writeStructField(destination, definition.index)
			if !ok {
				return errTypedFallback
			}
			if err := reader.readInto(field, depth+1); err != nil {
				return err
			}
		} else {
			key := reflect.New(destination.Type().Key()).Elem()
			if err := assignMapKey(key, name); err != nil {
				return err
			}
			// 不同字符串可能投影成同一个数字键；沿用通用路径的处理。
			if destination.MapIndex(key).IsValid() {
				return errTypedFallback
			}
			value := reflect.New(destination.Type().Elem()).Elem()
			if err := reader.readInto(value, depth+1); err != nil {
				return err
			}
			destination.SetMapIndex(key, value)
		}
	}
	return nil
}
