#include <memory>
#include <stdexcept>

#include "base_test.hpp"
#include "import_export/csv/csv_meta.hpp"
#include "import_export/file_type.hpp"
#include "logical_query_plan/import_node.hpp"
#include "storage/encoding_type.hpp"

namespace hyrise {

class ImportNodeTest : public BaseTest {
 protected:
  void SetUp() override {
    _import_node = ImportNode::make("table_name", "file_name", FileType::Csv, EncodingType::Unencoded);
  }

  std::shared_ptr<ImportNode> _import_node;
};

TEST_F(ImportNodeTest, Description) {
  EXPECT_EQ(_import_node->description(), "[Import] Name: 'table_name' (file type Csv, encoding Unencoded)");
}

TEST_F(ImportNodeTest, HashingAndEqualityCheck) {
  const auto another_import_node = ImportNode::make("table_name", "file_name", FileType::Csv, EncodingType::Unencoded);
  EXPECT_EQ(*_import_node, *another_import_node);
  EXPECT_EQ(_import_node->hash(), another_import_node->hash());

  // Verify that CSV options are also considered.
  const auto csv_config_node_1 = ImportNode::make("table_name", "file_name", FileType::Csv, EncodingType::Unencoded,
                                                  CsvParseConfig{.separator = ';'});
  const auto csv_config_node_2 = ImportNode::make("table_name", "file_name", FileType::Csv, EncodingType::Unencoded,
                                                  CsvParseConfig{.separator = '|'});
  const auto csv_config_node_3 = ImportNode::make("table_name", "file_name", FileType::Csv, EncodingType::Unencoded,
                                                  CsvParseConfig{.separator = '|'});
  EXPECT_NE(*csv_config_node_1, *csv_config_node_2);
  EXPECT_NE(*csv_config_node_1, *another_import_node);
  EXPECT_EQ(*csv_config_node_2, *csv_config_node_3);
}

TEST_F(ImportNodeTest, NodeExpressions) {
  EXPECT_TRUE(_import_node->node_expressions.empty());
}

TEST_F(ImportNodeTest, ColumnExpressions) {
  EXPECT_TRUE(_import_node->output_expressions().empty());
}

TEST_F(ImportNodeTest, Copy) {
  EXPECT_EQ(*_import_node, *_import_node->deep_copy());
}

TEST_F(ImportNodeTest, CopyWithCsvOptions) {
  const auto config = CsvParseConfig{.separator = ';', .quote = '`', .null_string = "-"};
  const auto node = ImportNode::make("table_name", "file_name", FileType::Csv, EncodingType::Unencoded, config);
  EXPECT_EQ(*node, *node->deep_copy());
}

TEST_F(ImportNodeTest, NoUniqueColumnCombinations) {
  EXPECT_THROW(_import_node->unique_column_combinations(), std::logic_error);
}

TEST_F(ImportNodeTest, NoOrderDependencies) {
  EXPECT_THROW(_import_node->order_dependencies(), std::logic_error);
}

}  // namespace hyrise
