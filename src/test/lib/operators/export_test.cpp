#include <cstdio>
#include <exception>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <utility>

#include "all_type_variant.hpp"
#include "base_test.hpp"
#include "import_export/csv/csv_meta.hpp"
#include "import_export/file_type.hpp"
#include "operators/export.hpp"
#include "operators/table_scan.hpp"
#include "operators/table_wrapper.hpp"
#include "storage/chunk_encoder.hpp"
#include "storage/table.hpp"
#include "storage/table_column_definition.hpp"
#include "types.hpp"
#include "utils/load_table.hpp"

namespace hyrise {

class OperatorsExportTest : public BaseTest {
 protected:
  void SetUp() override {
    TableColumnDefinitions column_definitions;
    column_definitions.emplace_back("a", DataType::Int, false);
    column_definitions.emplace_back("b", DataType::String, false);
    column_definitions.emplace_back("c", DataType::Float, false);

    table = std::make_shared<Table>(column_definitions, TableType::Data, ChunkOffset{2});

    std::remove(test_filename.c_str());
    std::remove(test_meta_filename.c_str());
  }

  void TearDown() override {
    std::remove(test_filename.c_str());
    std::remove(test_meta_filename.c_str());
  }

  std::shared_ptr<Table> table;
  const std::string test_filename = test_data_path + "export_test";
  const std::string test_meta_filename = test_filename + CsvMeta::META_FILE_EXTENSION;
  const std::string reference_filepath = "resources/test_data/";
  const std::map<FileType, std::string> reference_filenames{{FileType::Binary, "bin/float.bin"},
                                                            {FileType::Csv, "csv/float.csv"}};
  const std::map<FileType, std::string> file_extensions{{FileType::Binary, ".bin"}, {FileType::Csv, ".csv"}};
};

class OperatorsExportMultiFileTypeTest : public OperatorsExportTest, public ::testing::WithParamInterface<FileType> {};

INSTANTIATE_TEST_SUITE_P(FileTypes, OperatorsExportMultiFileTypeTest,
                         ::testing::Values(FileType::Csv, FileType::Binary), enum_formatter<FileType>);

TEST_P(OperatorsExportMultiFileTypeTest, ExportWithFileType) {
  auto table =
      std::make_shared<Table>(TableColumnDefinitions{{"a", DataType::Float, false}}, TableType::Data, ChunkOffset{5});
  table->append({1.1f});
  table->append({2.2f});
  table->append({3.3f});
  table->append({4.4f});

  auto table_wrapper = std::make_shared<TableWrapper>(std::move(table));
  table_wrapper->execute();

  const auto reference_filename = reference_filepath + reference_filenames.at(GetParam());
  auto exporter = std::make_shared<Export>(table_wrapper, test_filename, GetParam());
  exporter->execute();

  EXPECT_TRUE(file_exists(test_filename));
  EXPECT_TRUE(compare_files(reference_filename, test_filename));
}

TEST_P(OperatorsExportMultiFileTypeTest, ExportWithoutFileType) {
  auto table =
      std::make_shared<Table>(TableColumnDefinitions{{"a", DataType::Float, false}}, TableType::Data, ChunkOffset{5});
  table->append({1.1f});
  table->append({2.2f});
  table->append({3.3f});
  table->append({4.4f});

  auto table_wrapper = std::make_shared<TableWrapper>(std::move(table));
  table_wrapper->execute();

  auto filename = test_filename + file_extensions.at(GetParam());
  const auto reference_filename = reference_filepath + reference_filenames.at(GetParam());
  auto exporter = std::make_shared<Export>(table_wrapper, filename);
  exporter->execute();

  EXPECT_TRUE(file_exists(filename));
  EXPECT_TRUE(compare_files(reference_filename, filename));
}

TEST_P(OperatorsExportMultiFileTypeTest, NameAndDescription) {
  const auto exporter = std::make_shared<Export>(nullptr, "a/file/path", GetParam());
  const auto file_type = GetParam() == FileType::Binary ? "binary" : "csv";
  EXPECT_EQ(exporter->name(), "Export");
  EXPECT_EQ(exporter->description(DescriptionMode::SingleLine),
            std::string{"Export to 'a/file/path' ("} + file_type + ")");
  EXPECT_EQ(exporter->description(DescriptionMode::MultiLine),
            std::string{"Export\nto 'a/file/path'\n("} + file_type + ")");
}

TEST_F(OperatorsExportTest, DeepCopyWithCsvOptions) {
  table->append({1, "A;Z", 2.5f});
  const auto config = CsvParseConfig{.separator = ';', .quote = '`', .escape = '`'};
  const auto exporter =
      std::make_shared<Export>(std::make_shared<TableWrapper>(table), test_filename, FileType::Csv, config);
  const auto copy = exporter->deep_copy();
  copy->mutable_left_input()->execute();
  copy->execute();

  auto file = std::ifstream{test_filename};
  auto row = std::string{};
  ASSERT_TRUE(std::getline(file, row));
  EXPECT_EQ(row, "1;`A;Z`;2.5");
  EXPECT_EQ(process_csv_meta_file(test_meta_filename).config, config);
}

TEST_F(OperatorsExportTest, NonsensePath) {
  table->append({1, "hello", 3.5f});
  auto table_wrapper = std::make_shared<TableWrapper>(std::move(table));
  table_wrapper->execute();
  auto exporter = std::make_shared<Export>(table_wrapper, "this/path/does/not/exist.tbl");
  EXPECT_THROW(exporter->execute(), std::exception);
}

TEST_F(OperatorsExportTest, EmptyPathWithoutFileType) {
  table->append({1, "hello", 3.5f});
  auto table_wrapper = std::make_shared<TableWrapper>(std::move(table));
  table_wrapper->execute();

  EXPECT_THROW(std::make_shared<Export>(table_wrapper, ""), std::exception);
}

TEST_F(OperatorsExportTest, EmptyPathWithFileType) {
  table->append({1, "hello", 3.5f});
  auto table_wrapper = std::make_shared<TableWrapper>(std::move(table));
  table_wrapper->execute();

  auto exporter = std::make_shared<Export>(table_wrapper, "", FileType::Csv);

  EXPECT_THROW(exporter->execute(), std::exception);
}

TEST_F(OperatorsExportTest, UnknownFileExtension) {
  table->append({1, "hello", 3.5f});
  auto table_wrapper = std::make_shared<TableWrapper>(std::move(table));
  table_wrapper->execute();

  EXPECT_THROW(std::make_shared<Export>(table_wrapper, "not_existing_file.mp3"), std::exception);
}

}  // namespace hyrise
