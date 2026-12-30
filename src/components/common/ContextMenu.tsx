import { Check, ChevronRight, FileText, FileType2, Wand2 } from 'lucide-react';
import type { FC, MouseEvent } from 'react';
import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { ViewerOption } from '../../services/plugin/pluginFramework';
import { OVERRIDE_FORMAT_GROUPS, type OverrideFormat } from '../../utils/fileTypes';

interface ContextMenuProps {
  x: number;
  y: number;
  compatiblePlugins: ViewerOption[];
  defaultPluginId: string | null;
  onOpenAsText: () => void;
  onOpenAsFormat?: (format: OverrideFormat) => void;
  onOpenWithPlugin: (pluginId: string, setAsDefault: boolean) => void;
  onClose: () => void;
}

type ActiveSubmenu = 'none' | 'format' | 'plugin';

const MAIN_MENU_WIDTH = 200;
const MAIN_MENU_HEIGHT = 160;
const FORMAT_SUBMENU_WIDTH = 220;
const PLUGIN_SUBMENU_WIDTH = 224;
const VIEWPORT_PADDING = 8;

const computeSubmenuPosition = (rect: DOMRect, submenuWidth: number) => {
  const openLeft = rect.right + submenuWidth + VIEWPORT_PADDING > window.innerWidth;
  const x = openLeft ? Math.max(VIEWPORT_PADDING, rect.left - submenuWidth - 5) : rect.right + 5;
  const maxHeight = Math.floor(window.innerHeight * 0.7);
  const estimatedHeight = Math.min(maxHeight, 360);
  const y = Math.max(
    VIEWPORT_PADDING,
    Math.min(rect.top, window.innerHeight - estimatedHeight - VIEWPORT_PADDING)
  );
  return { x, y };
};

export const ContextMenu: FC<ContextMenuProps> = ({
  x,
  y,
  compatiblePlugins,
  defaultPluginId,
  onOpenAsText,
  onOpenAsFormat,
  onOpenWithPlugin,
  onClose,
}) => {
  const { t } = useTranslation();
  const menuRef = useRef<HTMLDivElement>(null);
  const [activeSubmenu, setActiveSubmenu] = useState<ActiveSubmenu>('none');
  const [submenuPosition, setSubmenuPosition] = useState({ x: 0, y: 0 });

  useEffect(() => {
    const handleClickOutside = (event: globalThis.MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(event.target as Node)) {
        const target = event.target as HTMLElement;
        if (!target.closest('[data-submenu="true"]')) {
          onClose();
        }
      }
    };

    const handleEscape = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        onClose();
      }
    };

    document.addEventListener('mousedown', handleClickOutside);
    document.addEventListener('keydown', handleEscape);

    return () => {
      document.removeEventListener('mousedown', handleClickOutside);
      document.removeEventListener('keydown', handleEscape);
    };
  }, [onClose]);

  const clampedX = Math.max(
    VIEWPORT_PADDING,
    Math.min(x, window.innerWidth - MAIN_MENU_WIDTH - VIEWPORT_PADDING)
  );
  const clampedY = Math.max(
    VIEWPORT_PADDING,
    Math.min(y, window.innerHeight - MAIN_MENU_HEIGHT - VIEWPORT_PADDING)
  );

  const handleOpenAsText = () => {
    onOpenAsText();
    onClose();
  };

  const handleOpenSubmenu = (submenu: 'format' | 'plugin', e: MouseEvent<HTMLButtonElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    const width = submenu === 'format' ? FORMAT_SUBMENU_WIDTH : PLUGIN_SUBMENU_WIDTH;
    setSubmenuPosition(computeSubmenuPosition(rect, width));
    setActiveSubmenu(submenu);
  };

  const handleFormatSelect = (format: OverrideFormat) => {
    if (onOpenAsFormat) {
      onOpenAsFormat(format);
    }
    onClose();
  };

  const handlePluginSelect = (pluginId: string, setAsDefault: boolean) => {
    onOpenWithPlugin(pluginId, setAsDefault);
    onClose();
  };

  return (
    <>
      <div
        ref={menuRef}
        className="fixed z-50 bg-white dark:bg-gray-800 border border-gray-200 dark:border-gray-700 rounded-lg shadow-lg py-2 min-w-48"
        style={{
          left: clampedX,
          top: clampedY,
        }}
      >
        {/* 以文本打开 */}
        <button
          type="button"
          onClick={handleOpenAsText}
          onMouseEnter={() => setActiveSubmenu('none')}
          className="w-full px-4 py-2 text-left text-sm text-gray-700 dark:text-gray-300 hover:bg-gray-100 dark:hover:bg-gray-700 flex items-center space-x-2 transition-colors"
        >
          <FileText className="w-4 h-4" />
          <span>{t('context.menu.open.as.text')}</span>
        </button>

        {/* 以指定格式打开（所有文件均显示） */}
        {onOpenAsFormat && (
          <button
            type="button"
            onMouseEnter={e => handleOpenSubmenu('format', e)}
            onClick={e => handleOpenSubmenu('format', e)}
            className="w-full px-4 py-2 text-left text-sm text-gray-700 dark:text-gray-300 hover:bg-gray-100 dark:hover:bg-gray-700 flex items-center justify-between transition-colors"
          >
            <div className="flex items-center space-x-2">
              <FileType2 className="w-4 h-4" />
              <span>{t('context.menu.open.as.format')}</span>
            </div>
            <ChevronRight className="w-4 h-4" />
          </button>
        )}

        {/* 打开方式（仅当有兼容插件时显示） */}
        {compatiblePlugins.length > 0 && (
          <button
            type="button"
            onMouseEnter={e => handleOpenSubmenu('plugin', e)}
            onClick={e => handleOpenSubmenu('plugin', e)}
            className="w-full px-4 py-2 text-left text-sm text-gray-700 dark:text-gray-300 hover:bg-gray-100 dark:hover:bg-gray-700 flex items-center justify-between transition-colors"
          >
            <div className="flex items-center space-x-2">
              <Wand2 className="w-4 h-4" />
              <span>{t('context.menu.open.with')}</span>
            </div>
            <ChevronRight className="w-4 h-4" />
          </button>
        )}
      </div>

      {/* 以指定格式打开子菜单 */}
      {activeSubmenu === 'format' && onOpenAsFormat && (
        <div
          data-submenu="true"
          className="fixed z-50 bg-white dark:bg-gray-800 border border-gray-200 dark:border-gray-700 rounded-lg shadow-lg py-1.5 min-w-52 max-h-[70vh] overflow-y-auto"
          style={{
            left: submenuPosition.x,
            top: submenuPosition.y,
          }}
        >
          {OVERRIDE_FORMAT_GROUPS.map((group, groupIndex) => (
            <div
              key={group.id}
              className={
                groupIndex > 0 ? 'mt-1 pt-1 border-t border-gray-100 dark:border-gray-700' : ''
              }
            >
              <div className="px-3 py-1 text-xs font-medium text-gray-400 dark:text-gray-500">
                {t(group.labelKey)}
              </div>
              {group.options.map(option => (
                <button
                  key={option.format}
                  type="button"
                  onClick={e => {
                    e.stopPropagation();
                    handleFormatSelect(option.format);
                  }}
                  className="w-full px-4 py-1.5 text-left text-sm text-gray-700 dark:text-gray-300 hover:bg-gray-100 dark:hover:bg-gray-700 transition-colors"
                >
                  {t(option.labelKey)}
                </button>
              ))}
            </div>
          ))}
        </div>
      )}

      {/* 打开方式子菜单 */}
      {activeSubmenu === 'plugin' && compatiblePlugins.length > 0 && (
        <div
          data-submenu="true"
          className="fixed z-50 bg-white dark:bg-gray-800 border border-gray-200 dark:border-gray-700 rounded-lg shadow-lg py-2 min-w-56 max-h-[70vh] overflow-y-auto"
          style={{
            left: submenuPosition.x,
            top: submenuPosition.y,
          }}
        >
          {compatiblePlugins.map(viewer => {
            const isDefault = viewer.id === defaultPluginId;
            const displayName = viewer.isBuiltIn ? t(viewer.name) : viewer.name;

            return (
              <button
                key={viewer.id}
                type="button"
                onClick={e => {
                  e.stopPropagation();
                  handlePluginSelect(viewer.id, true);
                }}
                className="w-full px-4 py-2 text-left text-sm text-gray-700 dark:text-gray-300 hover:bg-gray-100 dark:hover:bg-gray-700 flex items-center justify-between transition-colors"
              >
                <span>{displayName}</span>
                {isDefault && <Check className="w-3 h-3 text-blue-500" />}
              </button>
            );
          })}
        </div>
      )}
    </>
  );
};
