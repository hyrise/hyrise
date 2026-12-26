#include <memory>
#include <stdexcept>

#include "all_type_variant.hpp"
#include "base_test.hpp"
#include "import_export/csv/csv_meta.hpp"
#include "import_export/file_type.hpp"
#include "logical_query_plan/export_node.hpp"
#include "logical_query_plan/mock_node.hpp"

namespace hyrise {

class ExportNodeTest : public BaseTest {
 protected:
  void SetUp() override {
    _mock_node = MockNode::make(
        MockNode::ColumnDefinitions{{DataType::Int, "a"}, {DataType::Int, "b"}, {DataType::Int, "c"}}, "t_a");

    _export_node = ExportNode::make("file_name", FileType::Csv, _mock_node);
  }

  std::shared_ptr<ExportNode> _export_node;
  std::shared_ptr<MockNode> _mock_node;
};

TEST_F(ExportNodeTest, Description) {
  EXPECT_EQ(_export_node->description(), "[Export] to 'file_name' (csv)");
}

TEST_F(ExportNodeTest, HashingAndEqualityCheck) {
  const auto another_export_node = ExportNode::make("file_name", FileType::Csv, _mock_node);
  EXPECT_EQ(*_export_node, *another_export_node);
  EXPECT_EQ(_export_node->hash(), another_export_node->hash());

  // Verify that CSV options are also considered.
  const auto csv_config_node_1 =
      ExportNode::make("file_name", FileType::Csv, CsvParseConfig{.separator = ';'}, _mock_node);
  const auto csv_config_node_2 =
      ExportNode::make("file_name", FileType::Csv, CsvParseConfig{.separator = '|'}, _mock_node);
  const auto csv_config_node_3 =
      ExportNode::make("file_name", FileType::Csv, CsvParseConfig{.separator = '|'}, _mock_node);
  EXPECT_NE(*csv_config_node_1, *csv_config_node_2);
  EXPECT_NE(*csv_config_node_1, *another_export_node);
  EXPECT_EQ(*csv_config_node_2, *csv_config_node_3);
}

TEST_F(ExportNodeTest, NodeExpressions) {
  EXPECT_TRUE(_export_node->node_expressions.empty());
}

TEST_F(ExportNodeTest, ColumnExpressions) {
  EXPECT_TRUE(_export_node->output_expressions().empty());
}

TEST_F(ExportNodeTest, Copy) {
  EXPECT_EQ(*_export_node, *_export_node->deep_copy());
}

TEST_F(ExportNodeTest, CopyWithCsvOptions) {
  const auto config = CsvParseConfig{.separator = ';', .quote = '`', .null_string = "-"};
  const auto node = ExportNode::make("file_name", FileType::Csv, config, _mock_node);
  EXPECT_EQ(*node, *node->deep_copy());
}

TEST_F(ExportNodeTest, NoUniqueColumnCombinations) {
  EXPECT_THROW(_export_node->unique_column_combinations(), std::logic_error);
}

TEST_F(ExportNodeTest, NoOrderDependencies) {
  EXPECT_THROW(_export_node->order_dependencies(), std::logic_error);
}

}  // namespace hyrise
