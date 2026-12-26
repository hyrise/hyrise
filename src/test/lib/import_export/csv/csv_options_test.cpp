#include <memory>
#include <string>

#include "all_type_variant.hpp"
#include "base_test.hpp"
#include "import_export/csv/csv_meta.hpp"
#include "import_export/csv/csv_parser.hpp"
#include "sql/sql_pipeline_builder.hpp"
#include "sql/sql_pipeline_statement.hpp"
#include "storage/table.hpp"
#include "storage/table_column_definition.hpp"
#include "testing_assert.hpp"
#include "types.hpp"
#include "utils/check_table_equal.hpp"
#include "utils/load_table.hpp"

namespace hyrise {
class CsvOptionsTest : public BaseTest {};

TEST_F(CsvOptionsTest, ParseDelimiter) {
  const auto columns = std::vector{ColumnMeta{.name = "Int1", .type = "int"}, ColumnMeta{.name = "Int2", .type = "int"},
                                   ColumnMeta{.name = "Int3", .type = "int"}};
  const auto csv_meta = CsvMeta{.config = CsvParseConfig{.separator = ';'}, .columns = columns};
  const auto expected_table = CsvParser::parse("resources/test_data/csv/ints_semicolon_separator.csv", csv_meta);

  auto table_column_definitions = TableColumnDefinitions(columns.size());
  std::ranges::transform(columns, table_column_definitions.begin(), [&](const auto& column) {
    return TableColumnDefinition(column.name, data_type_to_string.right.at(column.type), column.nullable);
  });
  Hyrise::get().storage_manager.add_table(
      "delimiter_table",
      std::make_shared<Table>(table_column_definitions, TableType::Data, std::nullopt, UseMvcc::Yes));

  const auto sql_statement = std::string{
      "COPY delimiter_table FROM 'resources/test_data/csv/ints_semicolon_delimiter.csv' WITH (FORMAT CSV, DELIMITER "
      "';')"};
  const auto [status, tables] = SQLPipelineBuilder(sql_statement).create_pipeline().get_result_tables();

  EXPECT_EQ(status, SQLPipelineStatus::Success);
  EXPECT_TABLE_EQ(Hyrise::get().storage_manager.get_table("delimiter_table"), expected_table, OrderSensitivity::Yes,
                  TypeCmpMode::Strict, FloatComparisonMode::AbsoluteDifference);
}

TEST_F(CsvOptionsTest, ParseQuote) {
  const auto columns =
      std::vector{ColumnMeta{.name = "Int", .type = "int"}, ColumnMeta{.name = "String", .type = "string"}};
  const auto csv_meta = CsvMeta{.config = CsvParseConfig{.quote = '"'}, .columns = columns};
  const auto expected_table = CsvParser::parse("resources/test_data/csv/int_string2.csv", csv_meta);

  auto table_column_definitions = TableColumnDefinitions(columns.size());
  std::ranges::transform(columns, table_column_definitions.begin(), [&](const auto& column) {
    return TableColumnDefinition(column.name, data_type_to_string.right.at(column.type), column.nullable);
  });
  Hyrise::get().storage_manager.add_table(
      "quote_table", std::make_shared<Table>(table_column_definitions, TableType::Data, std::nullopt, UseMvcc::Yes));

  const auto sql_statement =
      std::string{"COPY quote_table FROM 'resources/test_data/csv/int_string_quoted.csv' WITH (FORMAT CSV, QUOTE '`')"};
  const auto [status, tables] = SQLPipelineBuilder(sql_statement).create_pipeline().get_result_tables();

  EXPECT_EQ(status, SQLPipelineStatus::Success);
  EXPECT_TABLE_EQ(Hyrise::get().storage_manager.get_table("quote_table"), expected_table, OrderSensitivity::Yes,
                  TypeCmpMode::Strict, FloatComparisonMode::AbsoluteDifference);
}

TEST_F(CsvOptionsTest, ParseNull) {
  const auto columns = std::vector{ColumnMeta{.name = "Float", .type = "float", .nullable = true},
                                   ColumnMeta{.name = "Int1", .type = "int", .nullable = true},
                                   ColumnMeta{.name = "Int2", .type = "int", .nullable = true}};
  const auto csv_meta = CsvMeta{.config = CsvParseConfig{}, .columns = columns};
  const auto expected_table = CsvParser::parse("resources/test_data/csv/float_int_with_null.csv", csv_meta);

  auto table_column_definitions = TableColumnDefinitions(columns.size());
  std::ranges::transform(columns, table_column_definitions.begin(), [&](const auto& column) {
    return TableColumnDefinition(column.name, data_type_to_string.right.at(column.type), column.nullable);
  });
  Hyrise::get().storage_manager.add_table(
      "null_table", std::make_shared<Table>(table_column_definitions, TableType::Data, std::nullopt, UseMvcc::Yes));

  const auto sql_statement = std::string{
      "COPY null_table FROM 'resources/test_data/csv/float_int_with_special_null.csv' WITH (FORMAT CSV, NULL 'EMPTY')"};
  const auto [status, tables] = SQLPipelineBuilder(sql_statement).create_pipeline().get_result_tables();

  EXPECT_EQ(status, SQLPipelineStatus::Success);
  EXPECT_TABLE_EQ(Hyrise::get().storage_manager.get_table("null_table"), expected_table, OrderSensitivity::Yes,
                  TypeCmpMode::Strict, FloatComparisonMode::AbsoluteDifference);
}

TEST_F(CsvOptionsTest, ParseNullMarkersInStringColumns) {
  const auto check_null_marker = [](const std::string& marker, const AllTypeVariant& expected_unquoted_empty_word,
                                    const AllTypeVariant& expected_empty_field) {
    SCOPED_TRACE("NULL = '" + marker + "'");
    const auto table_name = std::string{marker.empty() ? "empty_marker" : "custom_marker"};
    const auto columns = TableColumnDefinitions{{"id", DataType::Int, false}, {"value", DataType::String, true}};
    const auto target = std::make_shared<Table>(columns, TableType::Data, Chunk::DEFAULT_SIZE, UseMvcc::Yes);
    Hyrise::get().storage_manager.add_table(table_name, target);

    const auto sql =
        std::format("COPY {} FROM 'resources/test_data/csv/int_string_null_markers.csv' WITH (FORMAT CSV, NULL '{}')",
                    table_name, marker);
    const auto [status, tables] = SQLPipelineBuilder(sql).create_pipeline().get_result_tables();
    ASSERT_EQ(status, SQLPipelineStatus::Success);

    const auto expected = std::make_shared<Table>(columns, TableType::Data);
    expected->append({1, expected_unquoted_empty_word});  // EMPTY
    expected->append({2, "EMPTY"});                       // "EMPTY"
    expected->append({3, expected_empty_field});          //
    expected->append({4, ""});                            // ""
    expected->append({5, "empty"});                       // empty
    expected->append({6, "null"});                        // null
    EXPECT_TABLE_EQ_ORDERED(target, expected);
  };

  // With NULL 'EMPTY', only the unquoted word EMPTY becomes NULL. Both empty fields remain empty strings.
  check_null_marker("EMPTY", NullValue{}, pmr_string{""});

  // With NULL '', only the unquoted empty field becomes NULL. Quoted "" stays empty and EMPTY stays literal.
  check_null_marker("", pmr_string{"EMPTY"}, NullValue{});
}

TEST_F(CsvOptionsTest, ParseTPCHLineItem) {
  const auto expected_table = load_table("resources/test_data/tbl/tpch/sf-0.001/lineitem.tbl");

  // Create the table to have the proper columns ready for import.
  const auto create_table_statement =
      "CREATE TABLE lineitem ( l_orderkey INTEGER not null, l_partkey INTEGER not null, l_suppkey INTEGER not null, "
      "l_linenumber INTEGER not null, l_quantity DECIMAL(12,2) not null, l_extendedprice DECIMAL(12,2) not null, "
      "l_discount DECIMAL(12,2) not null, l_tax  DECIMAL(12,2) not null, l_returnflag CHAR(1) not null, l_linestatus "
      "CHAR(1) not null, l_shipdate DATE not null, l_commitdate DATE not null, l_receiptdate DATE not null, "
      "l_shipinstruct CHAR(25) not null, l_shipmode CHAR(10) not null, l_comment VARCHAR(44) not null );";
  const auto [create_status, create_tables] =
      SQLPipelineBuilder(create_table_statement).create_pipeline().get_result_tables();
  EXPECT_EQ(create_status, SQLPipelineStatus::Success);

  const auto sql_statement =
      "COPY lineitem FROM 'resources/test_data/csv/tpch/lineitem.csv' WITH (FORMAT CSV, DELIMITER '|')";
  const auto [status, tables] = SQLPipelineBuilder(sql_statement).create_pipeline().get_result_tables();
  EXPECT_EQ(status, SQLPipelineStatus::Success);
  EXPECT_TABLE_EQ(Hyrise::get().storage_manager.get_table("lineitem"), expected_table, OrderSensitivity::Yes,
                  TypeCmpMode::Strict, FloatComparisonMode::AbsoluteDifference);
}

TEST_F(CsvOptionsTest, ParseTPCHRegion) {
  const auto expected_table = load_table("resources/test_data/tbl/tpch/sf-0.001/region.tbl");

  // Create the table to have the proper columns ready for import.
  const auto create_table_statement =
      "CREATE TABLE region ( r_regionkey INTEGER not null, r_name CHAR(25) not null, r_comment VARCHAR(152) not null "
      ");";
  const auto [create_status, create_tables] =
      SQLPipelineBuilder(create_table_statement).create_pipeline().get_result_tables();
  EXPECT_EQ(create_status, SQLPipelineStatus::Success);

  const auto sql_statement =
      "COPY region FROM 'resources/test_data/csv/tpch/region.csv' WITH (FORMAT CSV, DELIMITER '|')";
  const auto [status, tables] = SQLPipelineBuilder(sql_statement).create_pipeline().get_result_tables();
  EXPECT_EQ(status, SQLPipelineStatus::Success);
  EXPECT_TABLE_EQ(Hyrise::get().storage_manager.get_table("region"), expected_table, OrderSensitivity::Yes,
                  TypeCmpMode::Strict, FloatComparisonMode::AbsoluteDifference);
}

}  // namespace hyrise
