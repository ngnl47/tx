package mongodriver

import (
	"context"
	"errors"
	"fmt"
	"math"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"

	"github.com/ngnl47/tx/storage"
	txmongo "github.com/ngnl47/tx/storage/mongo"
)

var errMongoDatabaseNotConfigured = errors.New("mongo database is not configured")

// Database 将官方 MongoDB driver 的 Database 适配为 tx Mongo runtime 使用的最小接口。
type Database struct {
	db *mongo.Database
}

var _ txmongo.Client = Database{}
var _ txmongo.IndexManager = Database{}

func NewDatabase(db *mongo.Database) Database {
	return Database{db: db}
}

// NativeDatabase 返回共享数据库句柄；连接只能由存储运行时关闭。
func (d Database) NativeDatabase() *mongo.Database { return d.db }

// EnsureIndexes 通过 MongoDB 的幂等 createIndexes 命令创建缺失索引。
// 同名定义不一致时由 MongoDB 返回冲突错误，调用方必须让启动失败。
func (d Database) EnsureIndexes(ctx context.Context, collection string, indexes []txmongo.IndexModel) error {
	if d.db == nil {
		return errMongoDatabaseNotConfigured
	}
	if len(indexes) == 0 {
		return nil
	}
	models, err := mongoIndexModels(indexes)
	if err != nil {
		return err
	}
	if _, err := d.db.Collection(collection).Indexes().CreateMany(ctx, models); err != nil {
		return mongoBackendError("create indexes", err)
	}
	return nil
}

func mongoIndexModels(indexes []txmongo.IndexModel) ([]mongo.IndexModel, error) {
	models := make([]mongo.IndexModel, 0, len(indexes))
	for _, index := range indexes {
		keys := make(bson.D, 0, len(index.Keys))
		for _, key := range index.Keys {
			keys = append(keys, bson.E{Key: key.Path, Value: mongoIndexOrder(key.Order)})
		}
		indexOptions := options.Index().SetBackground(true).SetName(index.Name)
		if index.Unique {
			indexOptions.SetUnique(true)
		}
		if len(index.Weights) > 0 {
			weights := make(bson.D, 0, len(index.Weights))
			for _, weight := range index.Weights {
				weights = append(weights, bson.E{Key: weight.Path, Value: weight.Weight})
			}
			indexOptions.SetWeights(weights)
		}
		if index.ExpireAfter != nil {
			if *index.ExpireAfter < 0 || *index.ExpireAfter > math.MaxInt32 {
				return nil, fmt.Errorf("mongo: index %q expireAfter %d is outside int32 seconds", index.Name, *index.ExpireAfter)
			}
			indexOptions.SetExpireAfterSeconds(int32(*index.ExpireAfter))
		}
		models = append(models, mongo.IndexModel{Keys: keys, Options: indexOptions})
	}
	return models, nil
}

func mongoIndexOrder(order string) any {
	switch order {
	case "1":
		return 1
	case "-1":
		return -1
	default:
		return order
	}
}

func (d Database) UpdateOne(ctx context.Context, collection string, filter txmongo.Filter, update map[string]any, applyOptions storage.ApplyOptions) (txmongo.UpdateResult, error) {
	return d.updateOne(ctx, collection, filter, update, applyOptions, false)
}

// UpdateOneDurable 在 majority 与 journal 确认后才报告成功，用于有状态直接写回。
func (d Database) UpdateOneDurable(ctx context.Context, collection string, filter txmongo.Filter, update map[string]any, applyOptions storage.ApplyOptions) (txmongo.UpdateResult, error) {
	return d.updateOne(ctx, collection, filter, update, applyOptions, true)
}

func (d Database) updateOne(ctx context.Context, collection string, filter txmongo.Filter, update map[string]any, applyOptions storage.ApplyOptions, durable bool) (txmongo.UpdateResult, error) {
	if d.db == nil {
		return txmongo.UpdateResult{}, errMongoDatabaseNotConfigured
	}
	query, err := mongoFilterDocument(filter)
	if err != nil {
		return txmongo.UpdateResult{}, err
	}
	target := d.db.Collection(collection)
	if durable {
		journal := true
		target = d.db.Collection(collection, options.Collection().SetWriteConcern(&writeconcern.WriteConcern{W: "majority", Journal: &journal}))
	}
	result, err := target.UpdateOne(
		ctx,
		query,
		update,
		options.Update().SetUpsert(applyOptions.Upsert),
	)
	if err != nil {
		return txmongo.UpdateResult{}, mongoBackendError("update one", err)
	}
	return txmongo.UpdateResult{MatchedCount: result.MatchedCount, UpsertedCount: result.UpsertedCount}, nil
}

// Reserve 以 majority 写关注原子预留区间并返回新上界。
// 并发首次创建遇到同一计数键冲突时，仅对已有且未越界的计数器再更新一次。
func (d Database) Reserve(ctx context.Context, collection, key string, size int64) (int64, error) {
	if d.db == nil {
		return 0, errMongoDatabaseNotConfigured
	}
	if collection == "" || key == "" || size <= 0 {
		return 0, errors.New("mongo: counter collection, key and positive size are required")
	}
	counters := d.db.Collection(collection, options.Collection().SetWriteConcern(writeconcern.Majority()))
	filter := bson.M{"_id": key, "value": bson.M{"$gte": int64(0), "$lte": math.MaxInt64 - size}}
	update := bson.M{"$inc": bson.M{"value": size}}
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
	res := counters.FindOneAndUpdate(ctx, filter, update, opts.SetUpsert(true))
	if err := res.Err(); err != nil && counterInsertConflict(err, key) {
		res = counters.FindOneAndUpdate(ctx, filter, update, opts.SetUpsert(false))
		if res.Err() == mongo.ErrNoDocuments {
			// 负值或区间耗尽也会触发同一冲突，保留原始拒绝原因。
			return 0, err
		}
	}
	var result struct {
		Value int64 `bson:"value"`
	}
	if err := res.Decode(&result); err != nil {
		return 0, mongoBackendError("reserve counter", err)
	}
	if result.Value < size {
		return 0, errors.New("mongo: counter returned an invalid upper bound")
	}
	return result.Value, nil
}

func counterInsertConflict(err error, key string) bool {
	cmd, ok := err.(mongo.CommandError)
	if !ok || cmd.Code != 11000 {
		return false
	}
	id, ok := cmd.Raw.Lookup("keyValue", "_id").StringValueOK()
	return ok && id == key
}

func (d Database) ReplaceOne(ctx context.Context, collection string, filter txmongo.Filter, doc map[string]any) (txmongo.ReplaceResult, error) {
	if d.db == nil {
		return txmongo.ReplaceResult{}, errMongoDatabaseNotConfigured
	}
	query, err := mongoFilterDocument(filter)
	if err != nil {
		return txmongo.ReplaceResult{}, err
	}
	result, err := d.db.Collection(collection).ReplaceOne(
		ctx,
		query,
		doc,
		options.Replace().SetUpsert(true),
	)
	if err != nil {
		return txmongo.ReplaceResult{}, mongoBackendError("replace one", err)
	}
	return txmongo.ReplaceResult{MatchedCount: result.MatchedCount, UpsertedCount: result.UpsertedCount}, nil
}

func (d Database) DeleteOne(ctx context.Context, collection string, filter txmongo.Filter) (txmongo.DeleteResult, error) {
	if d.db == nil {
		return txmongo.DeleteResult{}, errMongoDatabaseNotConfigured
	}
	query, err := mongoFilterDocument(filter)
	if err != nil {
		return txmongo.DeleteResult{}, err
	}
	result, err := d.db.Collection(collection).DeleteOne(ctx, query)
	if err != nil {
		return txmongo.DeleteResult{}, mongoBackendError("delete one", err)
	}
	return txmongo.DeleteResult{DeletedCount: result.DeletedCount}, nil
}

func (d Database) FindOne(ctx context.Context, collection string, filter txmongo.Filter, fields ...string) (map[string]any, bool, error) {
	if d.db == nil {
		return nil, false, errMongoDatabaseNotConfigured
	}
	query, err := mongoFilterDocument(filter)
	if err != nil {
		return nil, false, err
	}
	result := d.db.Collection(collection).FindOne(ctx, query, options.FindOne().SetProjection(projection(fields...)))
	err = result.Err()
	if err == mongo.ErrNoDocuments {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, mongoBackendError("find one", err)
	}
	var doc map[string]any
	if err := result.Decode(&doc); err != nil {
		return nil, false, err
	}
	return doc, true, nil
}

func mongoFilterDocument(filter txmongo.Filter) (bson.M, error) {
	if filter.Field == "" {
		return nil, errors.New("mongo: filter field is empty")
	}
	document := bson.M{filter.Field: filter.Value}
	for _, condition := range filter.Conditions {
		if condition.Field == "" {
			return nil, errors.New("mongo: filter condition field is empty")
		}
		if _, exists := document[condition.Field]; exists {
			return nil, fmt.Errorf("mongo: duplicate filter field %q", condition.Field)
		}
		document[condition.Field] = condition.Value
	}
	return document, nil
}

func (d Database) FindMany(ctx context.Context, collection string, filter txmongo.ValuesFilter, fields ...string) ([]map[string]any, []bool, error) {
	docs := make([]map[string]any, len(filter.Values))
	exists := make([]bool, len(filter.Values))
	if len(filter.Values) == 0 {
		return docs, exists, nil
	}
	if d.db == nil {
		return nil, nil, errMongoDatabaseNotConfigured
	}
	positions := make(map[string][]int, len(filter.Values))
	for i, value := range filter.Values {
		identity, err := mongoValueIdentity(value)
		if err != nil {
			return nil, nil, fmt.Errorf("mongo: encode batch filter value at index %d: %w", i, err)
		}
		positions[identity] = append(positions[identity], i)
	}
	cursor, err := d.db.Collection(collection).Find(ctx, bson.M{filter.Field: bson.M{"$in": filter.Values}}, options.Find().SetProjection(projectionWithRequiredField(fields, filter.Field)))
	if err != nil {
		return nil, nil, mongoBackendError("find many", err)
	}
	defer cursor.Close(ctx)

	for cursor.Next(ctx) {
		var doc map[string]any
		if err := cursor.Decode(&doc); err != nil {
			return nil, nil, err
		}
		value, ok := doc[filter.Field]
		if !ok {
			return nil, nil, fmt.Errorf("mongo: batch document is missing filter field %q", filter.Field)
		}
		identity, err := mongoValueIdentity(value)
		if err != nil {
			return nil, nil, fmt.Errorf("mongo: encode batch document filter field %q: %w", filter.Field, err)
		}
		indexes, ok := positions[identity]
		if !ok {
			return nil, nil, fmt.Errorf("mongo: batch document returned unexpected filter value %v for field %q", value, filter.Field)
		}
		for _, index := range indexes {
			docs[index] = doc
			exists[index] = true
		}
	}
	if err := cursor.Err(); err != nil {
		return nil, nil, mongoBackendError("find many cursor", err)
	}
	return docs, exists, nil
}

func mongoValueIdentity(value any) (string, error) {
	kind, encoded, err := bson.MarshalValue(value)
	if err != nil {
		return "", err
	}
	identity := make([]byte, len(encoded)+1)
	identity[0] = byte(kind)
	copy(identity[1:], encoded)
	return string(identity), nil
}

func mongoBackendError(operation string, err error) error {
	if err == nil || (!mongo.IsNetworkError(err) && !mongo.IsTimeout(err)) {
		return err
	}
	return storage.NewBackendError(storage.BackendMongo, operation, err)
}

func projection(fields ...string) bson.M {
	if len(fields) == 0 {
		return nil
	}
	out := bson.M{}
	for _, field := range fields {
		out[field] = 1
	}
	return out
}

func projectionWithRequiredField(fields []string, required string) bson.M {
	if len(fields) == 0 {
		return nil
	}
	projection := projection(fields...)
	if required != "" {
		projection[required] = 1
	}
	return projection
}
