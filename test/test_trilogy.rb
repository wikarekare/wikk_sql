#!/usr/local/bin/ruby
# Warning Site specific testing going on here!!!!!!!!!!
require 'minitest/autorun'
require 'wikk_configuration'
require 'wikk_sql' # from local lib path gets set to include lib
require_relative 'common_tests.rb'

class TestTrilogyAdaptor < Minitest::Test
  include CommonTests

  def setup
    key = WIKK::Configuration.new(__dir__ + '/conf/random_key.json')
    @config = WIKK::Configuration.new(__dir__ + '/conf/trilogy.json')
    @config.key = key.key
  end
end
