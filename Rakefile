# frozen_string_literal: true

require 'bundler/gem_tasks'
require 'minitest/test_task'

# Minitest::TestTask.create
# We need to run the tests for each DB adaptor
# separately, as each adds the same methods to
# the WIKK::SQL class, and we get conflict warnings
require 'rake/testtask'
adaptors = [ 'trilogy', 'mysql2', 'ruby-sql' ]

adaptor_tasks = adaptors.map do |adaptor|
  task_name = :"test_#{adaptor}"
  announce_task = :"announce_#{adaptor}"

  task announce_task do
    puts "\n=== Running #{task_name} ==="
  end

  Rake::TestTask.new(task_name => announce_task) do |t|
    t.libs << 'test'
    t.test_files = FileList["test/test_#{adaptor}.rb"]
    t.warning = true
  end

  task_name
end

desc 'Run all adaptor tests in isolated processes'
task test: adaptor_tasks

require 'rubocop/rake_task'
RuboCop::RakeTask.new

# We aren't running rubocop, as it spews out too much garbage
# Works fine in the editor
task default: [ :test ]
