#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "all_type_variant.hpp"
#include "base_test.hpp"
#include "concurrency/transaction_context.hpp"
#include "expression/expression_functional.hpp"
#include "hyrise.hpp"
#include "operators/get_table.hpp"
#include "operators/insert.hpp"
#include "operators/projection.hpp"
#include "operators/table_wrapper.hpp"
#include "operators/validate.hpp"
#include "storage/abstract_encoded_segment.hpp"
#include "storage/base_value_segment.hpp"
#include "storage/chunk_encoder.hpp"
#include "storage/table.hpp"
#include "testing_assert.hpp"
#include "types.hpp"
#include "utils/load_table.hpp"

namespace hyrise {

using namespace expression_functional;

class OperatorsInsertTest : public BaseTest {
 protected:
  void SetUp() override {}
};

TEST_F(OperatorsInsertTest, Name) {
  const auto table_wrapper = std::make_shared<TableWrapper>(Projection::dummy_table());
  const auto insert = std::make_shared<Insert>("a_table", nullptr);
  EXPECT_EQ(insert->name(), "Insert");
}

TEST_F(OperatorsInsertTest, SelfInsert) {
  auto table_name = "test_table";
  auto table = load_table("resources/test_data/tbl/float_int.tbl");
  // Insert Operator works with the Storage Manager, so the test table must also be known to the StorageManager
  Hyrise::get().storage_manager.add_table(table_name, table);

  auto get_table = std::make_shared<GetTable>(table_name);
  get_table->execute();

  auto insert = std::make_shared<Insert>(table_name, get_table);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);

  insert->execute();

  context->commit();

  // Check that row has been inserted.
  EXPECT_EQ(table->row_count(), 6);
  EXPECT_EQ(table->get_chunk(ChunkID{0})->size(), 3);
  EXPECT_EQ(table->get_chunk(ChunkID{1})->size(), 3);
  EXPECT_EQ((*table->get_chunk(ChunkID{0})->get_segment(ColumnID{1}))[ChunkOffset{0}], AllTypeVariant(12345));
  EXPECT_EQ((*table->get_chunk(ChunkID{0})->get_segment(ColumnID{0}))[ChunkOffset{0}], AllTypeVariant(458.7f));
  EXPECT_EQ((*table->get_chunk(ChunkID{1})->get_segment(ColumnID{1}))[ChunkOffset{0}], AllTypeVariant(12345));
  EXPECT_EQ((*table->get_chunk(ChunkID{1})->get_segment(ColumnID{0}))[ChunkOffset{0}], AllTypeVariant(458.7f));

  EXPECT_EQ(table->get_chunk(ChunkID{0})->get_segment(ColumnID{0})->size(), 3);
  EXPECT_EQ(table->get_chunk(ChunkID{0})->get_segment(ColumnID{1})->size(), 3);
  EXPECT_EQ(table->get_chunk(ChunkID{1})->get_segment(ColumnID{0})->size(), 3);
  EXPECT_EQ(table->get_chunk(ChunkID{1})->get_segment(ColumnID{1})->size(), 3);
}

TEST_F(OperatorsInsertTest, InsertRespectChunkSize) {
  auto table_name = "test1";
  auto table_name2 = "test2";

  // 3 Rows, chunk_size = 4
  auto table = load_table("resources/test_data/tbl/int.tbl", ChunkOffset{4});
  Hyrise::get().storage_manager.add_table(table_name, table);

  // 10 Rows
  auto table2 = load_table("resources/test_data/tbl/10_ints.tbl");
  Hyrise::get().storage_manager.add_table(table_name2, table2);

  auto get_table2 = std::make_shared<GetTable>(table_name2);
  get_table2->execute();

  auto insert = std::make_shared<Insert>(table_name, get_table2);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  EXPECT_EQ(table->chunk_count(), 4);
  EXPECT_EQ(table->get_chunk(ChunkID{0})->size(), 3);
  EXPECT_EQ(table->get_chunk(ChunkID{3})->size(), 2);
  EXPECT_EQ(table->row_count(), 13);
}

TEST_F(OperatorsInsertTest, MultipleChunks) {
  auto table_name = "test1";
  auto table_name2 = "test2";

  // 3 Rows
  auto table = load_table("resources/test_data/tbl/int.tbl", ChunkOffset{2});
  Hyrise::get().storage_manager.add_table(table_name, table);

  // 10 Rows
  auto table2 = load_table("resources/test_data/tbl/10_ints.tbl", ChunkOffset{3});
  Hyrise::get().storage_manager.add_table(table_name2, table2);

  auto get_table2 = std::make_shared<GetTable>(table_name2);
  get_table2->execute();

  auto insert = std::make_shared<Insert>(table_name, get_table2);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  EXPECT_EQ(table->chunk_count(), 7);
  EXPECT_EQ(table->get_chunk(ChunkID{1})->size(), 1);
  EXPECT_EQ(table->get_chunk(ChunkID{6})->size(), 2);
  EXPECT_EQ(table->row_count(), 13);
}

TEST_F(OperatorsInsertTest, CompressedChunks) {
  auto table_name = "test1";
  auto table_name2 = "test2";

  // 3 Rows
  auto table = load_table("resources/test_data/tbl/int.tbl", ChunkOffset{2});
  Hyrise::get().storage_manager.add_table(table_name, table);
  ChunkEncoder::encode_all_chunks(table);

  // 10 Rows
  auto table2 = load_table("resources/test_data/tbl/10_ints.tbl");
  Hyrise::get().storage_manager.add_table(table_name2, table2);

  auto get_table2 = std::make_shared<GetTable>(table_name2);
  get_table2->execute();

  auto insert = std::make_shared<Insert>(table_name, get_table2);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  EXPECT_EQ(table->chunk_count(), 7);
  EXPECT_EQ(table->get_chunk(ChunkID{6})->size(), 2);
  EXPECT_EQ(table->row_count(), 13);
}

TEST_F(OperatorsInsertTest, Rollback) {
  auto table_name = "test3";

  auto table = load_table("resources/test_data/tbl/int.tbl", ChunkOffset{4});
  Hyrise::get().storage_manager.add_table(table_name, table);

  auto get_table1 = std::make_shared<GetTable>(table_name);
  get_table1->execute();

  auto insert = std::make_shared<Insert>(table_name, get_table1);
  auto context1 = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context1);
  insert->execute();

  const auto check = [&]() {
    auto get_table2 = std::make_shared<GetTable>(table_name);
    get_table2->execute();
    auto validate = std::make_shared<Validate>(get_table2);
    auto context2 = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
    validate->set_transaction_context(context2);
    validate->execute();
    EXPECT_EQ(validate->get_output()->row_count(), 3);
  };
  check();

  context1->rollback(RollbackReason::User);
  check();
}

TEST_F(OperatorsInsertTest, RollbackIncreaseInvalidRowCount) {
  auto t_name = "test1";

  // Set Up
  auto t = load_table("resources/test_data/tbl/int.tbl", ChunkOffset{10});
  Hyrise::get().storage_manager.add_table(t_name, t);
  auto row_count = t->row_count();
  EXPECT_EQ(Hyrise::get().storage_manager.get_table(t_name)->chunk_count(), 1);

  // Insert rows again
  auto gt1 = std::make_shared<GetTable>(t_name);
  gt1->execute();
  auto ins = std::make_shared<Insert>(t_name, gt1);
  auto context1 = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  ins->set_transaction_context(context1);
  ins->execute();

  EXPECT_EQ(Hyrise::get().storage_manager.get_table(t_name)->row_count(), row_count * 2);
  // `load_table()` has marked the first chunk as immutable.
  EXPECT_EQ(Hyrise::get().storage_manager.get_table(t_name)->chunk_count(), 2);
  EXPECT_EQ(Hyrise::get().storage_manager.get_table(t_name)->get_chunk(ChunkID{0})->invalid_row_count(), 0);
  EXPECT_EQ(Hyrise::get().storage_manager.get_table(t_name)->get_chunk(ChunkID{1})->invalid_row_count(), 0);

  // Rollback Insert - invalidate inserted rows
  context1->rollback(RollbackReason::User);

  EXPECT_EQ(Hyrise::get().storage_manager.get_table(t_name)->get_chunk(ChunkID{0})->invalid_row_count(), 0);
  EXPECT_EQ(Hyrise::get().storage_manager.get_table(t_name)->get_chunk(ChunkID{1})->invalid_row_count(), 3);
}

TEST_F(OperatorsInsertTest, InsertStringNullValue) {
  auto table_name = "test1";
  auto table_name2 = "test2";

  auto table = load_table("resources/test_data/tbl/string_with_null.tbl", ChunkOffset{4});
  Hyrise::get().storage_manager.add_table(table_name, table);

  auto table2 = load_table("resources/test_data/tbl/string_with_null.tbl", ChunkOffset{4});
  Hyrise::get().storage_manager.add_table(table_name2, table2);

  auto get_table2 = std::make_shared<GetTable>(table_name2);
  get_table2->execute();

  auto insert = std::make_shared<Insert>(table_name, get_table2);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  EXPECT_EQ(table->chunk_count(), 2);
  EXPECT_EQ(table->row_count(), 8);

  auto null_val = (*(table->get_chunk(ChunkID{1})->get_segment(ColumnID{0})))[ChunkOffset{2}];
  EXPECT_TRUE(variant_is_null(null_val));
}

TEST_F(OperatorsInsertTest, InsertIntFloatNullValues) {
  auto table_name = "test1";
  auto table_name2 = "test2";

  auto table = load_table("resources/test_data/tbl/int_float_with_null.tbl", ChunkOffset{3});
  Hyrise::get().storage_manager.add_table(table_name, table);

  auto table2 = load_table("resources/test_data/tbl/int_float_with_null.tbl", ChunkOffset{4});
  Hyrise::get().storage_manager.add_table(table_name2, table2);

  auto get_table2 = std::make_shared<GetTable>(table_name2);
  get_table2->execute();

  auto insert = std::make_shared<Insert>(table_name, get_table2);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  EXPECT_EQ(table->chunk_count(), 4);
  EXPECT_EQ(table->row_count(), 8);

  auto null_val_int = (*(table->get_chunk(ChunkID{2})->get_segment(ColumnID{0})))[ChunkOffset{2}];
  EXPECT_TRUE(variant_is_null(null_val_int));

  auto null_val_float = (*(table->get_chunk(ChunkID{2})->get_segment(ColumnID{1})))[ChunkOffset{1}];
  EXPECT_TRUE(variant_is_null(null_val_float));
}

TEST_F(OperatorsInsertTest, InsertNullIntoNonNull) {
  auto table_name = "test1";
  auto table_name2 = "test2";

  auto table = load_table("resources/test_data/tbl/int_float.tbl", ChunkOffset{3});
  Hyrise::get().storage_manager.add_table(table_name, table);

  auto table2 = load_table("resources/test_data/tbl/int_float_with_null.tbl", ChunkOffset{4});
  Hyrise::get().storage_manager.add_table(table_name2, table2);

  auto get_table2 = std::make_shared<GetTable>(table_name2);
  get_table2->execute();

  auto insert = std::make_shared<Insert>(table_name, get_table2);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  EXPECT_THROW(insert->execute(), std::logic_error);
  context->rollback(RollbackReason::Conflict);
}

TEST_F(OperatorsInsertTest, InsertSingleNullFromDummyProjection) {
  auto table_name = "test1";

  auto table = load_table("resources/test_data/tbl/float_with_null.tbl", ChunkOffset{4});
  Hyrise::get().storage_manager.add_table(table_name, table);

  auto dummy_wrapper = std::make_shared<TableWrapper>(Projection::dummy_table());
  dummy_wrapper->execute();

  // 0 + NULL to create an int-NULL
  auto projection = std::make_shared<Projection>(dummy_wrapper, expression_vector(add_(0.0f, null_())));
  projection->execute();

  auto insert = std::make_shared<Insert>(table_name, projection);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  EXPECT_EQ(table->chunk_count(), 2);
  EXPECT_EQ(table->row_count(), 5);

  auto null_val = (*(table->get_chunk(ChunkID{1})->get_segment(ColumnID{0})))[ChunkOffset{0}];
  EXPECT_TRUE(variant_is_null(null_val));
}

TEST_F(OperatorsInsertTest, InsertIntoEmptyTable) {
  auto column_definitions = TableColumnDefinitions{};
  column_definitions.emplace_back("a", DataType::Int, false);
  column_definitions.emplace_back("b", DataType::Float, false);

  const auto target_table =
      std::make_shared<Table>(column_definitions, TableType::Data, Chunk::DEFAULT_SIZE, UseMvcc::Yes);
  Hyrise::get().storage_manager.add_table("target_table", target_table);

  const auto table_int_float = load_table("resources/test_data/tbl/int_float.tbl");

  const auto table_wrapper = std::make_shared<TableWrapper>(table_int_float);
  table_wrapper->execute();

  const auto insert = std::make_shared<Insert>("target_table", table_wrapper);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  EXPECT_TABLE_EQ_ORDERED(target_table, table_int_float);
}

// Test inserting an empty table (might happen with queries like `INSERT INTO target_table SELECT a FROM source_table
// WHERE 1 = 0`).
TEST_F(OperatorsInsertTest, InsertEmptyTable) {
  const auto columns = TableColumnDefinitions{TableColumnDefinition("a", DataType::Int, false)};
  const auto target = std::make_shared<Table>(columns, TableType::Data, Chunk::DEFAULT_SIZE, UseMvcc::Yes);
  Hyrise::get().storage_manager.add_table("target_table", target);
  ASSERT_EQ(target->chunk_count(), 0);

  const auto input = std::make_shared<TableWrapper>(Table::create_dummy_table(columns));
  input->execute();

  const auto insert = std::make_shared<Insert>("target_table", input);
  const auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  EXPECT_EQ(target->row_count(), 0);
  EXPECT_EQ(target->chunk_count(), 0);
}

TEST_F(OperatorsInsertTest, SetMaxBeginCID) {
  auto column_definitions = TableColumnDefinitions{};
  column_definitions.emplace_back("a", DataType::Int, false);
  column_definitions.emplace_back("b", DataType::Float, false);

  const auto target_table =
      std::make_shared<Table>(column_definitions, TableType::Data, Chunk::DEFAULT_SIZE, UseMvcc::Yes);
  Hyrise::get().storage_manager.add_table("target_table", target_table);

  const auto table_int_float = load_table("resources/test_data/tbl/int_float.tbl");

  const auto table_wrapper = std::make_shared<TableWrapper>(table_int_float);
  table_wrapper->execute();

  const auto insert = std::make_shared<Insert>("target_table", table_wrapper);
  const auto context = std::make_shared<TransactionContext>(TransactionID{1}, CommitID{2}, AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();

  const auto& chunk = target_table->get_chunk(ChunkID{0});
  ASSERT_TRUE(chunk->mvcc_data());
  EXPECT_EQ(chunk->mvcc_data()->max_begin_cid.load(), MAX_COMMIT_ID);

  context->commit();

  EXPECT_EQ(chunk->mvcc_data()->max_begin_cid.load(), CommitID{2});
}

// We are the last pending Insert operator for a chunk. Thus, we mark the chunk as immutable on commit/rollback.
TEST_F(OperatorsInsertTest, MarkSingleChunkImmutable) {
  for (const auto do_commit : {true, false}) {
    const auto column_definitions = TableColumnDefinitions{{"a", DataType::Int, false}};
    const auto target_table =
        std::make_shared<Table>(column_definitions, TableType::Data, ChunkOffset{2}, UseMvcc::Yes);
    if (Hyrise::get().storage_manager.has_table("target_table")) {
      Hyrise::get().storage_manager.drop_table("target_table");
    }
    Hyrise::get().storage_manager.add_table("target_table", target_table);

    const auto values_to_insert = std::make_shared<Table>(column_definitions, TableType::Data);
    values_to_insert->append({int32_t{1}});
    values_to_insert->append({int32_t{2}});

    const auto table_wrapper = std::make_shared<TableWrapper>(values_to_insert);
    const auto insert = std::make_shared<Insert>("target_table", table_wrapper);
    const auto transaction_context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);

    EXPECT_EQ(target_table->chunk_count(), 0);
    insert->set_transaction_context(transaction_context);
    execute_all({table_wrapper, insert});
    EXPECT_FALSE(insert->execute_failed());
    ASSERT_EQ(target_table->chunk_count(), 1);

    EXPECT_TRUE(target_table->last_chunk()->is_mutable());
    EXPECT_EQ(target_table->last_chunk()->mvcc_data()->pending_inserts(), 1);

    if (do_commit) {
      transaction_context->commit();
    } else {
      transaction_context->rollback(RollbackReason::User);
    }

    EXPECT_FALSE(target_table->last_chunk()->is_mutable());
    EXPECT_EQ(target_table->last_chunk()->mvcc_data()->pending_inserts(), 0);
    // Making chunks immutable should trigger encoding and generation of pruning statistics.
    EXPECT_TRUE(
        std::dynamic_pointer_cast<AbstractEncodedSegment>(target_table->last_chunk()->get_segment(ColumnID{0})));
    EXPECT_TRUE(target_table->last_chunk()->pruning_statistics());
  }
}

// Multiple Insert operators insert into the same chunk. The operator that finishes last marks the chunk as immutable on
// commit/rollback. A concurrency stress test can be found at `stress_test.cpp` (ConcurrentInsertsSetChunksImmutable).
TEST_F(OperatorsInsertTest, MarkSingleChunkImmutableMultipleOperators) {
  for (const auto do_commit : {true, false}) {
    const auto column_definitions = TableColumnDefinitions{{"a", DataType::Int, false}};
    const auto target_table =
        std::make_shared<Table>(column_definitions, TableType::Data, ChunkOffset{2}, UseMvcc::Yes);
    if (Hyrise::get().storage_manager.has_table("target_table")) {
      Hyrise::get().storage_manager.drop_table("target_table");
    }
    Hyrise::get().storage_manager.add_table("target_table", target_table);

    EXPECT_EQ(target_table->chunk_count(), 0);

    const auto transaction_contexts = std::vector{
        Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No),
        Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No),
    };

    for (auto& transaction_context : transaction_contexts) {
      const auto values_to_insert = std::make_shared<Table>(column_definitions, TableType::Data);
      values_to_insert->append({int32_t{1}});

      const auto table_wrapper = std::make_shared<TableWrapper>(values_to_insert);
      const auto insert = std::make_shared<Insert>("target_table", table_wrapper);

      insert->set_transaction_context(transaction_context);
      execute_all({table_wrapper, insert});
      EXPECT_FALSE(insert->execute_failed());
    }

    ASSERT_EQ(target_table->chunk_count(), 1);
    EXPECT_TRUE(target_table->last_chunk()->is_mutable());
    EXPECT_EQ(target_table->last_chunk()->mvcc_data()->pending_inserts(), 2);

    // The first operator finishes, but it does not mark the chunk since the second operator is still pending.
    if (do_commit) {
      transaction_contexts[0]->commit();
    } else {
      transaction_contexts[0]->rollback(RollbackReason::User);
    }
    EXPECT_TRUE(target_table->last_chunk()->is_mutable());
    EXPECT_EQ(target_table->last_chunk()->mvcc_data()->pending_inserts(), 1);
    EXPECT_TRUE(std::dynamic_pointer_cast<BaseValueSegment>(target_table->last_chunk()->get_segment(ColumnID{0})));
    EXPECT_FALSE(target_table->last_chunk()->pruning_statistics());

    // The second operator marks the chunk as immutable once it finishes.
    if (do_commit) {
      transaction_contexts[1]->commit();
    } else {
      transaction_contexts[1]->rollback(RollbackReason::User);
    }
    EXPECT_FALSE(target_table->last_chunk()->is_mutable());
    EXPECT_EQ(target_table->last_chunk()->mvcc_data()->pending_inserts(), 0);
    // Making chunks immutable should trigger encoding and generation of pruning statistics.
    EXPECT_TRUE(
        std::dynamic_pointer_cast<AbstractEncodedSegment>(target_table->last_chunk()->get_segment(ColumnID{0})));
    EXPECT_TRUE(target_table->last_chunk()->pruning_statistics());
  }
}

// We insert into multiple chunks, which we mark as immutable on commit/rollback.
TEST_F(OperatorsInsertTest, MarkMultipleChunksImmutable) {
  for (const auto do_commit : {true, false}) {
    const auto column_definitions = TableColumnDefinitions{{"a", DataType::Int, false}};
    const auto target_table =
        std::make_shared<Table>(column_definitions, TableType::Data, ChunkOffset{2}, UseMvcc::Yes);
    if (Hyrise::get().storage_manager.has_table("target_table")) {
      Hyrise::get().storage_manager.drop_table("target_table");
    }
    Hyrise::get().storage_manager.add_table("target_table", target_table);

    const auto values_to_insert = std::make_shared<Table>(column_definitions, TableType::Data);
    for (auto value = int32_t{0}; value < 9; ++value) {
      values_to_insert->append({value});
    }

    const auto table_wrapper = std::make_shared<TableWrapper>(values_to_insert);
    const auto insert = std::make_shared<Insert>("target_table", table_wrapper);
    const auto transaction_context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);

    EXPECT_EQ(target_table->chunk_count(), 0);
    insert->set_transaction_context(transaction_context);
    execute_all({table_wrapper, insert});
    EXPECT_FALSE(insert->execute_failed());
    ASSERT_EQ(target_table->chunk_count(), 5);

    for (auto chunk_id = ChunkID{0}; chunk_id < 5; ++chunk_id) {
      EXPECT_TRUE(target_table->get_chunk(chunk_id)->is_mutable());
      EXPECT_EQ(target_table->get_chunk(chunk_id)->mvcc_data()->pending_inserts(), 1);
    }

    if (do_commit) {
      transaction_context->commit();
    } else {
      transaction_context->rollback(RollbackReason::User);
    }

    // The last chunk is not marked as immutable because it is not full.
    EXPECT_TRUE(target_table->last_chunk()->is_mutable());
    EXPECT_EQ(target_table->last_chunk()->mvcc_data()->pending_inserts(), 0);
    EXPECT_TRUE(std::dynamic_pointer_cast<BaseValueSegment>(target_table->last_chunk()->get_segment(ColumnID{0})));
    EXPECT_FALSE(target_table->last_chunk()->pruning_statistics());

    // Previous chunks are marked as immutable by ourselves.
    for (auto chunk_id = ChunkID{0}; chunk_id < 4; ++chunk_id) {
      const auto& chunk = target_table->get_chunk(chunk_id);
      EXPECT_FALSE(chunk->is_mutable());
      EXPECT_EQ(chunk->mvcc_data()->pending_inserts(), 0);
      EXPECT_TRUE(std::dynamic_pointer_cast<AbstractEncodedSegment>(chunk->get_segment(ColumnID{0})));
      EXPECT_TRUE(chunk->pruning_statistics());
    }
  }
}

TEST_F(OperatorsInsertTest, QueryTableWithoutChunks) {
  const auto table =
      Table::create_dummy_table(TableColumnDefinitions{TableColumnDefinition("column", DataType::Int, false)});
  Hyrise::get().storage_manager.add_table("empty_table", table);

  const auto [status, tables] = SQLPipelineBuilder{"SELECT * FROM empty_table"}.create_pipeline().get_result_tables();
  EXPECT_EQ(status, SQLPipelineStatus::Success);
  ASSERT_EQ(tables.size(), 1);
  EXPECT_TRUE(tables[0]->empty());
}

TEST_F(OperatorsInsertTest, InsertNullFromEncodedSegment) {
  const auto target_table_name = std::string{"target_table"};
  const auto source_table_name = std::string{"source_table"};

  // Create target table with a nullable column.
  auto column_definitions = TableColumnDefinitions{};
  column_definitions.emplace_back("a", DataType::Int, true);
  const auto target_table =
      std::make_shared<Table>(column_definitions, TableType::Data, Chunk::DEFAULT_SIZE, UseMvcc::Yes);
  Hyrise::get().storage_manager.add_table(target_table_name, target_table);

  const auto source_table =
      std::make_shared<Table>(column_definitions, TableType::Data, Chunk::DEFAULT_SIZE, UseMvcc::Yes);
  source_table->append({int32_t{1}});
  source_table->append({NullValue{}});
  source_table->append({int32_t{17}});

  source_table->last_chunk()->set_immutable();

  // Encode the source table to take fallback path (segment_with_iterators).
  ChunkEncoder::encode_all_chunks(source_table);

  const auto source_segment = source_table->get_chunk(ChunkID{0})->get_segment(ColumnID{0});
  ASSERT_FALSE(std::dynamic_pointer_cast<BaseValueSegment>(source_segment));

  Hyrise::get().storage_manager.add_table(source_table_name, source_table);

  auto get_table = std::make_shared<GetTable>(source_table_name);
  get_table->execute();

  auto insert = std::make_shared<Insert>(target_table_name, get_table);
  auto context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No);
  insert->set_transaction_context(context);
  insert->execute();
  context->commit();

  ASSERT_EQ(target_table->row_count(), 3);

  const auto target_segment = target_table->get_chunk(ChunkID{0})->get_segment(ColumnID{0});
  EXPECT_EQ((*target_segment)[ChunkOffset{0}], AllTypeVariant{int32_t{1}});
  EXPECT_TRUE(variant_is_null((*target_segment)[ChunkOffset{1}]));
  EXPECT_EQ((*target_segment)[ChunkOffset{2}], AllTypeVariant{int32_t{17}});
}

}  // namespace hyrise
