import { useConfigStore } from '@/store/configStore';
import { Toggle } from '@/components/ui';
import { useSystemReducedMotion } from './useSceneFx';

/** One explicit preference per skin, shared by desktop settings and mobile navigation. */
export function SceneFxControls({ mode }: { mode: 'spider' | 'galaxy' }) {
    const theme = useConfigStore(state => state.theme);
    const setTheme = useConfigStore(state => state.setTheme);
    const reduced = useSystemReducedMotion();
    const name = mode === 'spider' ? '蜘蛛三维动效' : '银河三维动效';
    const enabled = (mode === 'spider' ? theme.spiderFx?.enabled : theme.galaxyFx?.enabled) === true;
    return <div className="space-y-2">
        <div className="flex items-center justify-between gap-4">
            <span className="text-sm text-t1">{name}</span>
            <Toggle aria-label={name} checked={enabled} onCheckedChange={value =>
                setTheme(mode === 'spider' ? { spiderFx: { enabled: value } } : { galaxyFx: { enabled: value } })} />
        </div>
        <p className="text-xs text-t3">{reduced
            ? '系统已开启减少动态效果，当前显示静态主题；开关偏好仍会保留。'
            : '默认关闭；开启后显示与任务关联的装饰动画。'}</p>
    </div>;
}
