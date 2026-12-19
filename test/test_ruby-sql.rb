#!/usr/local/bin/ruby
# Warning Site specific testing going on here!!!!!!!!!!
require 'minitest/autorun'
require 'wikk_configuration'
require 'wikk_sql' # from local lib path gets set to include lib
require_relative 'common_tests.rb'

class TestRubyMySQLAdaptor < Minitest::Test
  include CommonTests

  def setup
    key = WIKK::Configuration.new(__dir__ + '/conf/random_key.json')
    @config = WIKK::Configuration.new(__dir__ + '/conf/ruby-mysql.json')
    @config.key = key.key
  end

  def teardown
    # Nothing to do
  end
end
